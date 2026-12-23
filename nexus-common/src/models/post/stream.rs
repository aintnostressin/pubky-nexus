use std::sync::Arc;

use super::trust_filter::{self, AuthorPost};
use super::{
    collection_item_keys, Bookmark, PostCounts, PostDetails, PostKind, PostStore, PostView,
};
use crate::db::kv::sorted_sets::{self, SORTED_PREFIX};
use crate::db::kv::{ScoreAction, SortOrder};
use crate::db::queries::get::TrustRule;
use crate::db::{get_neo4j_graph, get_redis_cache, queries, Cache, Graph, GraphError, GraphResult};
use crate::models::error::{ModelError, ModelResult};
use crate::models::follow::FollowStore;
use crate::types::{DomainTrust, Pagination, StreamReach, StreamSorting, WotDepth};
use futures::stream::{self, StreamExt};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use tokio::task::spawn;
use tokio::time::{timeout, Duration};
use tracing::warn;
use utoipa::ToSchema;

pub const POST_TIMELINE_KEY_PARTS: [&str; 3] = ["Posts", "Global", "Timeline"];
pub const POST_TOTAL_ENGAGEMENT_KEY_PARTS: [&str; 3] = ["Posts", "Global", "TotalEngagement"];
pub const POST_PER_USER_KEY_PARTS: [&str; 2] = ["Posts", "AuthorParents"];
pub const POST_REPLIES_PER_USER_KEY_PARTS: [&str; 2] = ["Posts", "AuthorReplies"];
pub const POST_REPLIES_PER_POST_KEY_PARTS: [&str; 2] = ["Posts", "PostReplies"];
const BOOKMARKS_USER_KEY_PARTS: [&str; 2] = ["Bookmarks", "User"];

#[derive(ToSchema, Deserialize, Debug, Clone, PartialEq, Default)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum StreamSource {
    PostReplies {
        post_id: String,
        author_id: String,
    },
    Following {
        observer_id: String,
    },
    Followers {
        observer_id: String,
    },
    Friends {
        observer_id: String,
    },
    Bookmarks {
        observer_id: String,
    },
    Author {
        author_id: String,
    },
    AuthorReplies {
        author_id: String,
    },
    Collection {
        author_id: String,
        post_id: String,
    },
    /// Collection posts that contain the post `author_id:post_id` as an item.
    PostCollections {
        author_id: String,
        post_id: String,
    },
    /// Posts authored by users in the observer's Web of Trust (transitive FOLLOWS, 1..=depth).
    Wot {
        observer_id: String,
        depth: WotDepth,
    },
    /// Posts by users whom the observer's Web of Trust has tagged with a `domain_tags` label.
    /// `trust = Me` restricts the taggers to the observer alone (depth-0 self set).
    /// Includes the observer's own posts when they themselves carry a matching label.
    WotDomain {
        observer_id: String,
        trust: DomainTrust,
        domain_tags: Vec<String>,
    },
    #[default]
    All,
}

impl StreamSource {
    /// The observer-anchored source that streams posts authored by `reach`.
    pub fn from_reach(observer_id: String, reach: StreamReach) -> StreamSource {
        match reach {
            StreamReach::Followers => StreamSource::Followers { observer_id },
            StreamReach::Following => StreamSource::Following { observer_id },
            StreamReach::Friends => StreamSource::Friends { observer_id },
            StreamReach::Wot(depth) => StreamSource::Wot { observer_id, depth },
        }
    }

    /// Low-cardinality source value and optional WoT depth for telemetry.
    pub(crate) fn telemetry_dimensions(&self) -> (&'static str, Option<u8>) {
        match self {
            StreamSource::PostReplies { .. } => ("post_replies", None),
            StreamSource::Following { .. } => ("following", None),
            StreamSource::Followers { .. } => ("followers", None),
            StreamSource::Friends { .. } => ("friends", None),
            StreamSource::Bookmarks { .. } => ("bookmarks", None),
            StreamSource::Author { .. } => ("author", None),
            StreamSource::AuthorReplies { .. } => ("author_replies", None),
            StreamSource::Collection { .. } => ("collection", None),
            StreamSource::PostCollections { .. } => ("post_collections", None),
            StreamSource::Wot { depth, .. } => ("wot", Some(depth.get())),
            StreamSource::WotDomain { trust, .. } => (
                "wot_domain",
                Some(match trust {
                    DomainTrust::Me => 0,
                    DomainTrust::Network(depth) => depth.get(),
                }),
            ),
            StreamSource::All => ("all", None),
        }
    }

    pub fn get_observer(&self) -> Option<&str> {
        match self {
            StreamSource::Followers { observer_id }
            | StreamSource::Following { observer_id }
            | StreamSource::Friends { observer_id }
            | StreamSource::Bookmarks { observer_id }
            | StreamSource::Wot { observer_id, .. }
            | StreamSource::WotDomain { observer_id, .. } => Some(observer_id),
            _ => None,
        }
    }

    /// Domain-trust tag labels carried by `WotDomain`; `None` for other sources.
    pub fn get_domain_tags(&self) -> Option<&[String]> {
        match self {
            StreamSource::WotDomain { domain_tags, .. } => Some(domain_tags),
            _ => None,
        }
    }

    /// Author whose posts are streamed. Collection and PostCollections return
    /// `None`: their `author_id` names the anchoring post, not the streamed
    /// authors, and `post_stream` filters on `author.id` whenever this is `Some`.
    pub fn get_author(&self) -> Option<&str> {
        match self {
            StreamSource::PostReplies {
                author_id,
                post_id: _,
            } => Some(author_id),
            StreamSource::Author { author_id } => Some(author_id),
            StreamSource::AuthorReplies { author_id } => Some(author_id),
            _ => None,
        }
    }

    /// Post the stream is anchored on; `None` unless the source is PostCollections.
    pub fn get_anchor_post(&self) -> Option<(&str, &str)> {
        match self {
            StreamSource::PostCollections { author_id, post_id } => Some((author_id, post_id)),
            _ => None,
        }
    }
}

/// Post-kind filter for streams. Any filter routes the query to the Cypher
/// path: the Redis sorted-set indexes carry no kind or lock information.
#[derive(Debug, Clone, PartialEq)]
pub enum KindFilter {
    /// Only posts of exactly this kind.
    Kind(PostKind),
    /// Posts of any kind except the listed ones. A post with a missing (NULL)
    /// kind is never excluded. One stored as `unknown` is excluded only when
    /// [`PostKind::Unknown`] is listed; which callers can list it is the API's
    /// rule, not this filter's.
    Exclude(Vec<PostKind>),
    /// Only posts with a lock attached, of any kind. Lives here rather than as
    /// a separate filter because the sidebar picks one content filter at a time.
    Locked,
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Default, Clone)]
#[serde(rename_all = "snake_case")]
pub struct PostKeyStream {
    pub post_keys: Vec<String>,
    pub last_post_score: Option<u64>,
}

impl PostKeyStream {
    pub fn new(post_keys: Vec<String>, last_post_score: Option<u64>) -> Self {
        Self {
            post_keys,
            last_post_score,
        }
    }

    // Iterate over tuples of (post_key, score) to extract the post keys and capture the last score
    pub fn from_scored_entries(entries: Vec<(String, f64)>) -> Self {
        let last_post_score = entries.last().map(|(_, score)| score.round() as u64);
        let post_keys = entries.into_iter().map(|(key, _)| key).collect();
        Self::new(post_keys, last_post_score)
    }

    pub fn is_empty(&self) -> bool {
        self.post_keys.is_empty()
    }
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Default)]
pub struct PostStream(pub Vec<PostView>);

/// Which posts a stream reads, and which page of them.
#[derive(Debug, Default)]
pub struct PostStreamInput<'a> {
    pub source: StreamSource,
    pub pagination: Pagination,
    pub order: SortOrder,
    pub sorting: StreamSorting,
    pub viewer_id: Option<&'a str>,
    pub tags: Option<Vec<String>>,
    pub kind: Option<KindFilter>,
}

impl PostStream {
    pub fn extend(&mut self, post_stream: PostStream) {
        self.0.extend(post_stream.0);
    }

    /// The shared sets `post` belongs in, as joined key parts and score, as a full
    /// reindex places it. Only a root post has any.
    pub(crate) fn shared_set_entries(post: &AuthorPost) -> Vec<(String, f64)> {
        if post.is_reply {
            return Vec::new();
        }
        vec![
            (POST_TIMELINE_KEY_PARTS.join(":"), post.indexed_at as f64),
            (
                POST_TOTAL_ENGAGEMENT_KEY_PARTS.join(":"),
                post.engagement as f64,
            ),
        ]
    }
}

/// Pages through the lists a [`PostStore`] keeps the posts in, or through a graph query where no
/// list holds the answer, and searches the posts by label and by content.
///
/// It writes nothing. The posts it returns whole come from a [`PostStore`], and who an observer's
/// reach holds from a [`FollowStore`], both over the same connections.
#[derive(Clone)]
pub struct PostStreamStore {
    pub(super) graph: Arc<dyn Graph>,
    pub(super) cache: Arc<dyn Cache>,
    post_store: PostStore,
    follow_store: FollowStore,
}

impl PostStreamStore {
    pub fn new(graph: Arc<dyn Graph>, cache: Arc<dyn Cache>) -> Self {
        Self {
            post_store: PostStore::new(graph.clone(), cache.clone()),
            follow_store: FollowStore::new(graph.clone(), cache.clone()),
            graph,
            cache,
        }
    }

    /// Over the process-wide connections, for the callers that are given no store.
    pub fn process_wide() -> ModelResult<Self> {
        Ok(Self::new(get_neo4j_graph()?, get_redis_cache()?))
    }

    /// The page of posts `input` asks for; `None` when it is empty.
    pub async fn stream(&self, input: PostStreamInput<'_>) -> ModelResult<Option<PostStream>> {
        let viewer_id = input.viewer_id;
        match self.keys(input).await? {
            Some(stream) => Ok(Some(self.by_keys(viewer_id, &stream.post_keys).await?)),
            None => Ok(None),
        }
    }

    /// As [`Self::stream`], the keys of the posts only.
    pub async fn keys(&self, input: PostStreamInput<'_>) -> ModelResult<Option<PostKeyStream>> {
        let stream = self.collect_keys(input).await?;
        Ok((!stream.is_empty()).then_some(stream))
    }

    async fn collect_keys(&self, input: PostStreamInput<'_>) -> ModelResult<PostKeyStream> {
        // Collection has its own envelope-driven resolution path (neither
        // sorted-set index nor Cypher).
        if let StreamSource::Collection { author_id, post_id } = &input.source {
            let Pagination { skip, limit, .. } = input.pagination;
            return self.collection_items(author_id, post_id, skip, limit).await;
        }

        // WoT sources emit observability metrics (spec v3.1). Capture the source
        // label and depth before `source` is consumed by the query below.
        let wot = wot_dimensions(&input.source);
        if let Some((source, depth)) = wot {
            super::metrics::record_wot_request(source, depth);
        }

        // Decide whether to use index or fallback to graph query
        let use_index = can_use_index(&input.sorting, &input.source, &input.tags, &input.kind);
        // The trust filter hides an unranked author's posts from everyone, so
        // their own ALL timeline gets them back.
        let own_posts_viewer = match (&input.source, &input.sorting, &input.tags, input.viewer_id) {
            (StreamSource::All, StreamSorting::Timeline, None, Some(viewer)) => {
                trust_filter::may_hide_posts(&*self.cache)
                    .await?
                    .then_some(viewer)
            }
            _ => None,
        };
        let rule = self
            .trust_rule(&input.source, use_index, own_posts_viewer)
            .await?;

        let started = std::time::Instant::now();
        let result = match use_index {
            true => self.keys_from_index(input, own_posts_viewer).await,
            false => self
                .scored_from_graph(input, rule)
                .await
                .map(PostKeyStream::from_scored_entries),
        };

        // Record duration on both success and error paths, so timeouts / DB errors
        // are not silently dropped from the latency histogram.
        if let Some((source, depth)) = wot {
            super::metrics::record_wot_result(
                source,
                depth,
                started.elapsed(),
                result.as_ref().ok().map(|keys| keys.post_keys.len()),
            );
        }

        result
    }

    /// Serves `input` from the graph for the reach-filtered tag search and
    /// returns every row with its sorting score (timestamp for timeline,
    /// engagement count otherwise), skipping the sorted-set indexes even where
    /// one exists. WoT metrics are recorded under the `search_*` sources, so
    /// they stay apart from the post stream's.
    ///
    /// # Errors
    /// Returns [`ModelError::GraphOperationFailed`] on graph failures, including
    /// `GraphError::QueryTimeout` when the query exceeds its budget.
    pub(super) async fn scored_keys(
        &self,
        input: PostStreamInput<'_>,
    ) -> ModelResult<Vec<(String, f64)>> {
        let wot = wot_dimensions(&input.source)
            .map(|(_, depth)| (super::metrics::SEARCH_WOT_SOURCE, depth));
        if let Some((source, depth)) = wot {
            super::metrics::record_wot_request(source, depth);
        }

        let started = std::time::Instant::now();
        let result = self.scored_from_graph(input, None).await;

        if let Some((source, depth)) = wot {
            super::metrics::record_wot_result(
                source,
                depth,
                started.elapsed(),
                result.as_ref().ok().map(Vec::len),
            );
        }

        result
    }

    /// A `source=all` stream served from the graph hides the authors the shared
    /// sorted sets hide, once a ranking has been applied to them.
    async fn trust_rule<'a>(
        &self,
        source: &StreamSource,
        use_index: bool,
        own_posts_viewer: Option<&'a str>,
    ) -> ModelResult<Option<TrustRule<'a>>> {
        if use_index
            || !matches!(source, StreamSource::All)
            || !trust_filter::is_ranking_applied(&*self.cache).await?
        {
            return Ok(None);
        }
        let rule = own_posts_viewer.map_or(TrustRule::Ranked, TrustRule::RankedAndViewer);
        Ok(Some(rule))
    }

    /// The global timeline with the viewer's own root posts merged in, paged as
    /// one sorted set would page them.
    async fn merged_timeline(
        &self,
        viewer_id: &str,
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<PostKeyStream> {
        // Each set yields at most the whole window up to the page's end, so the
        // merged list can be skipped and limited like one set.
        let skip = pagination.skip.unwrap_or(0);
        let window = Pagination {
            skip: Some(0),
            limit: pagination.limit.map(|limit| skip + limit),
            ..pagination
        };
        let own_key_parts = [&POST_PER_USER_KEY_PARTS[..], &[viewer_id]].concat();
        let (global, own) = tokio::try_join!(
            self.list(&POST_TIMELINE_KEY_PARTS, order.clone(), window),
            self.list(&own_key_parts, order.clone(), window)
        )?;
        let own = own
            .into_iter()
            .map(|(post_id, score)| (format!("{viewer_id}:{post_id}"), score));
        let entries = global.into_iter().chain(own).collect();

        let page = merge_scored(entries, &order)
            .into_iter()
            .skip(skip)
            .take(pagination.limit.unwrap_or(usize::MAX))
            .collect();
        Ok(PostKeyStream::from_scored_entries(page))
    }

    /// The page of the sorted set at `key_parts`; empty when there is no such set.
    async fn list(
        &self,
        key_parts: &[&str],
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<Vec<(String, f64)>> {
        let page = self.find_list(key_parts, order, pagination).await?;
        Ok(page.unwrap_or_default())
    }

    /// As [`Self::list`], `None` when there is no such set.
    pub(super) async fn find_list(
        &self,
        key_parts: &[&str],
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<Option<Vec<(String, f64)>>> {
        let key = key_parts.join(":");
        let page = sorted_sets::get_range(
            &*self.cache,
            SORTED_PREFIX,
            &key,
            // A page runs from its highest score, `start`, down to `end`.
            pagination.end,
            pagination.start,
            pagination.skip,
            pagination.limit,
            order,
        )
        .await?;
        Ok(page)
    }

    // Fetch posts from index
    async fn keys_from_index(
        &self,
        input: PostStreamInput<'_>,
        own_posts_viewer: Option<&str>,
    ) -> ModelResult<PostKeyStream> {
        let PostStreamInput {
            source,
            pagination,
            order,
            sorting,
            tags,
            ..
        } = input;

        match (source, tags) {
            // Global post streams
            (StreamSource::All, None) => match own_posts_viewer {
                Some(viewer) => self.merged_timeline(viewer, order, pagination).await,
                None => self.global_posts(sorting, order, pagination).await,
            },
            // Streams by tags
            (StreamSource::All, Some(tags)) if tags.len() == 1 => {
                self.posts_by_label(&tags[0], sorting, pagination).await
            }
            // Bookmark streams
            (StreamSource::Bookmarks { observer_id }, None) => {
                self.bookmarked_posts(&observer_id, order, pagination).await
            }
            // Stream of replies to specific a post
            (StreamSource::PostReplies { author_id, post_id }, None) => {
                self.post_replies(&author_id, &post_id, order, pagination)
                    .await
            }
            // Stream of parent post from a given author
            (StreamSource::Author { author_id }, None) => {
                self.author_posts(&author_id, order, pagination).await
            }
            // Streams of replies from a given author
            (StreamSource::AuthorReplies { author_id }, None) => {
                self.author_replies(&author_id, order, pagination).await
            }
            // Streams by simple source/reach: Following, Followers, Friends
            (source, None) => self.posts_by_reach(source, order, pagination).await,
            _ => Ok(PostKeyStream::default()),
        }
    }

    async fn collection_items(
        &self,
        author_id: &str,
        post_id: &str,
        skip: Option<usize>,
        limit: Option<usize>,
    ) -> ModelResult<PostKeyStream> {
        let Some(details) = self.post_store.details(author_id, post_id).await? else {
            return Ok(PostKeyStream::default());
        };
        if !matches!(details.kind, PostKind::Collection) {
            return Ok(PostKeyStream::default());
        }
        let items = match collection_item_keys(&details.content) {
            Ok(items) => items,
            Err(e) => {
                warn!("Collection {author_id}:{post_id} envelope malformed: {e}");
                return Ok(PostKeyStream::default());
            }
        };

        let skip = skip.unwrap_or(0);
        let limit = limit.unwrap_or(usize::MAX);

        // Dead refs were already dropped, so slicing cannot shorten a page.
        let post_keys: Vec<String> = items
            .into_iter()
            .map(|(item_author_id, item_post_id)| format!("{item_author_id}:{item_post_id}"))
            .skip(skip)
            .take(limit)
            .collect();

        Ok(PostKeyStream::new(post_keys, None))
    }

    /// Fetches the posts and their scores from the graph.
    async fn scored_from_graph(
        &self,
        input: PostStreamInput<'_>,
        trust_rule: Option<TrustRule<'_>>,
    ) -> ModelResult<Vec<(String, f64)>> {
        let query = queries::get::post_stream(
            input.source,
            input.sorting,
            input.order,
            &input.tags,
            input.pagination,
            input.kind,
            trust_rule,
        )?;

        // The 10-second budget covers execution AND row streaming: execute()
        // only submits the query and the heavy work (ORDER BY materializes at
        // the first pull) happens while streaming, so a timeout on execute
        // alone lets a slow query run until the HTTP layer's 408.
        let entries: GraphResult<Vec<(String, f64)>> = timeout(Duration::from_secs(10), async {
            let mut result = self.graph.execute(query).await?;

            // Each row's sorting score (timestamp for timeline, engagement
            // otherwise); the last one is the pagination cursor.
            let mut entries = Vec::new();
            while let Some(row) = result.try_next().await? {
                let author_id: String = row.get("author_id")?;
                let post_id: String = row.get("post_id")?;
                let score: i64 = row.get("score")?;
                entries.push((format!("{author_id}:{post_id}"), score as f64));
            }
            Ok(entries)
        })
        .await
        .map_err(|_| GraphError::QueryTimeout)?;
        Ok(entries?)
    }

    async fn global_posts(
        &self,
        sorting: StreamSorting,
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<PostKeyStream> {
        let key_parts = match sorting {
            StreamSorting::TotalEngagement => POST_TOTAL_ENGAGEMENT_KEY_PARTS,
            StreamSorting::Timeline => POST_TIMELINE_KEY_PARTS,
        };
        let posts = self.list(&key_parts, order, pagination).await?;
        Ok(PostKeyStream::from_scored_entries(posts))
    }

    async fn posts_by_label(
        &self,
        label: &str,
        sorting: StreamSorting,
        pagination: Pagination,
    ) -> ModelResult<PostKeyStream> {
        let pagination = Pagination {
            skip: Some(pagination.skip.unwrap_or(0)),
            limit: Some(pagination.limit.unwrap_or(10)),
            ..pagination
        };
        let posts = self
            .search_by_label(label, Some(sorting), pagination)
            .await?
            .unwrap_or_default();

        let last_post_score = posts.last().map(|entry| entry.score as u64);
        let post_keys = posts.into_iter().map(|entry| entry.post_key).collect();
        Ok(PostKeyStream::new(post_keys, last_post_score))
    }

    /// The root posts of an author, without the replies.
    pub async fn author_posts(
        &self,
        author_id: &str,
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<PostKeyStream> {
        self.author_list(&POST_PER_USER_KEY_PARTS, author_id, order, pagination)
            .await
    }

    /// The replies an author wrote.
    async fn author_replies(
        &self,
        author_id: &str,
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<PostKeyStream> {
        let key_parts = &POST_REPLIES_PER_USER_KEY_PARTS;
        self.author_list(key_parts, author_id, order, pagination)
            .await
    }

    /// The page of an author's own list, which holds their post ids.
    async fn author_list(
        &self,
        key_parts: &[&str],
        author_id: &str,
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<PostKeyStream> {
        let key_parts = [key_parts, &[author_id]].concat();
        let posts = self.list(&key_parts, order, pagination).await?;
        let post_keys = posts
            .into_iter()
            .map(|(post_id, score)| (format!("{author_id}:{post_id}"), score))
            .collect();
        Ok(PostKeyStream::from_scored_entries(post_keys))
    }

    /// The posts of the users the observer follows, is followed by, or both.
    async fn posts_by_reach(
        &self,
        source: StreamSource,
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<PostKeyStream> {
        let custom_limit = Some(200);
        let observer_id = source.get_observer();
        let user_ids = match &source {
            StreamSource::Following { observer_id } => {
                self.follow_store
                    .following(observer_id, None, custom_limit)
                    .await?
                    .unwrap_or_default()
                    .0
            }
            StreamSource::Followers { observer_id } => {
                self.follow_store
                    .followers(observer_id, None, custom_limit)
                    .await?
                    .unwrap_or_default()
                    .0
            }
            StreamSource::Friends { observer_id } => {
                self.follow_store
                    .friends(observer_id, None, custom_limit)
                    .await?
                    .unwrap_or_default()
                    .0
            }
            _ => vec![],
        }
        .into_iter()
        .filter(|user_id| Some(user_id.as_str()) != observer_id)
        .collect::<Vec<_>>();

        let post_keys = self.posts_of_users(user_ids, order, pagination).await?;
        Ok(PostKeyStream::from_scored_entries(post_keys))
    }

    pub async fn bookmarked_posts(
        &self,
        user_id: &str,
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<PostKeyStream> {
        let key_parts = [&BOOKMARKS_USER_KEY_PARTS[..], &[user_id]].concat();
        let posts = self.list(&key_parts, order, pagination).await?;
        Ok(PostKeyStream::from_scored_entries(posts))
    }

    pub async fn post_replies(
        &self,
        author_id: &str,
        post_id: &str,
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<PostKeyStream> {
        let key_parts = [&POST_REPLIES_PER_POST_KEY_PARTS[..], &[author_id, post_id]].concat();
        let posts = self.list(&key_parts, order, pagination).await?;
        Ok(PostKeyStream::from_scored_entries(posts))
    }

    // Streams for followers / followings / friends are expensive.
    // We are truncating to the first 200 user_ids. We could also random draw 200.
    // TODO rethink, we could also fallback to graph
    async fn posts_of_users(
        &self,
        user_ids: Vec<String>,
        order: SortOrder,
        pagination: Pagination,
    ) -> ModelResult<Vec<(String, f64)>> {
        // Limit the number of user IDs to process to the first 200
        let max_user_ids = 200;
        // We do not apply skip and limit here, as we need the full sorted set
        let full_set = Pagination {
            skip: None,
            limit: None,
            ..pagination
        };

        // Bounded to protect the pool; `buffered` keeps equal-score ties in input
        // order through the stable re-sort below; items owned so the future stays `Send`.
        let mut post_keys: Vec<(f64, String)> =
            stream::iter(user_ids.into_iter().take(max_user_ids).map(|user_id| {
                let order = order.clone();
                async move {
                    let key_parts = [&POST_PER_USER_KEY_PARTS[..], &[user_id.as_str()]].concat();
                    let posts = self.list(&key_parts, order, full_set).await?;
                    Ok::<_, ModelError>(
                        posts
                            .into_iter()
                            .map(|(post_id, score)| (score, format!("{user_id}:{post_id}")))
                            .collect::<Vec<_>>(),
                    )
                }
            }))
            .buffered(8)
            .try_collect::<Vec<Vec<_>>>()
            .await?
            .into_iter()
            .flatten()
            .collect();

        // Sort all the collected posts globally by their score (descending)
        post_keys.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));

        // Apply global skip and limit after sorting
        Ok(post_keys
            .into_iter()
            .skip(pagination.skip.unwrap_or(0))
            .take(pagination.limit.unwrap_or(usize::MAX))
            .map(|(score, post_key)| (post_key, score))
            .collect())
    }

    /// The posts `post_keys` name, in that order, without the ones that don't exist.
    pub async fn by_keys(
        &self,
        viewer_id: Option<&str>,
        post_keys: &[String],
    ) -> ModelResult<PostStream> {
        let viewer_id = viewer_id.map(Arc::from);
        let mut handles = Vec::with_capacity(post_keys.len());

        for post_key in post_keys {
            let Some((author_id, post_id)) = post_key.split_once(':') else {
                warn!("Invalid post_key format (missing ':'): {post_key}");
                continue;
            };
            let author_id = author_id.to_string();
            let viewer_id = viewer_id.clone();
            let post_id = post_id.to_string();
            let post_store = self.post_store.clone();
            let handle = spawn(async move {
                post_store
                    .view(&author_id, &post_id, viewer_id.as_deref(), None, None)
                    .await
            });
            handles.push(handle);
        }

        let mut post_views = Vec::with_capacity(post_keys.len());

        for handle in handles {
            if let Some(post_view) = handle.await.map_err(ModelError::from_generic)?? {
                post_views.push(post_view);
            }
        }

        Ok(PostStream(post_views))
    }
}

/// WoT metric label and depth for `source`; `None` for non-WoT sources.
fn wot_dimensions(source: &StreamSource) -> Option<(&'static str, u8)> {
    match source {
        StreamSource::Wot { depth, .. } => Some(("wot", depth.get())),
        // depth-0 is the "Me" self trust set; 1..=3 is the follow-network reach.
        StreamSource::WotDomain { trust, .. } => Some((
            "wot_domain",
            match trust {
                DomainTrust::Me => 0,
                DomainTrust::Network(depth) => depth.get(),
            },
        )),
        _ => None,
    }
}

// Determine if we have a quick access sorted set for this combination
fn can_use_index(
    sorting: &StreamSorting,
    source: &StreamSource,
    tags: &Option<Vec<String>>,
    kind: &Option<KindFilter>,
) -> bool {
    if kind.is_some() {
        return false;
    }
    match (sorting, source, tags) {
        // We have a sorted set for posts by a specific author
        (StreamSorting::Timeline, StreamSource::Author { .. }, None) => true,
        // We have a sorted set for global for any sorting
        (_, StreamSource::All, None) => true,
        // We have a sorted set for posts by tags for any sorting for a single tag
        (_, StreamSource::All, Some(tags)) if tags.len() == 1 => true,
        // We can use sorted set for posts by source only for timeline
        (StreamSorting::Timeline, StreamSource::Following { .. }, None) => true,
        (StreamSorting::Timeline, StreamSource::Followers { .. }, None) => true,
        (StreamSorting::Timeline, StreamSource::Friends { .. }, None) => true,
        // We have a sorted set for bookmarks only for timeline
        (StreamSorting::Timeline, StreamSource::Bookmarks { .. }, None) => true,
        // We can use sorted set of post replies
        (_, StreamSource::PostReplies { .. }, _) => true,
        // We can use sorted set of author replies
        (_, StreamSource::AuthorReplies { .. }, _) => true,
        // Other combinations require querying the graph
        _ => false,
    }
}

/// The lists a post is in, each a Redis sorted set.
impl PostStore {
    /// Adds the post to a Redis sorted set using the `indexed_at` timestamp as the score.
    pub async fn add_to_timeline(&self, details: &PostDetails) -> ModelResult<()> {
        let element = format!("{}:{}", details.author, details.id);
        let score = details.indexed_at as f64;
        Ok(trust_filter::add(
            &*self.cache,
            &POST_TIMELINE_KEY_PARTS,
            &[(score, element.as_str())],
        )
        .await?)
    }

    /// Adds the post to a Redis sorted set using the `indexed_at` timestamp as the score.
    pub async fn remove_from_timeline(&self, author_id: &str, post_id: &str) -> ModelResult<()> {
        let element = format!("{author_id}:{post_id}");
        self.remove_from_list(&POST_TIMELINE_KEY_PARTS, element.as_str())
            .await
    }

    /// Adds the post to a Redis sorted set using the `indexed_at` timestamp as the score.
    pub async fn add_to_author_posts(&self, details: &PostDetails) -> ModelResult<()> {
        let key_parts = [&POST_PER_USER_KEY_PARTS[..], &[details.author.as_str()]].concat();
        let score = details.indexed_at as f64;
        self.add_to_list(&key_parts, score, details.id.as_str())
            .await
    }

    /// Adds the post to a Redis sorted set using the `indexed_at` timestamp as the score.
    pub async fn remove_from_author_posts(
        &self,
        author_id: &str,
        post_id: &str,
    ) -> ModelResult<()> {
        let key_parts = [&POST_PER_USER_KEY_PARTS[..], &[author_id]].concat();
        self.remove_from_list(&key_parts, post_id).await
    }

    /// Adds the post response to a Redis sorted set using the `indexed_at` timestamp as the score.
    pub async fn add_to_post_replies(
        &self,
        parent_post_key_parts: &[&str; 2],
        author_id: &str,
        reply_id: &str,
        indexed_at: i64,
    ) -> ModelResult<()> {
        let key_parts = [&POST_REPLIES_PER_POST_KEY_PARTS[..], parent_post_key_parts].concat();
        let score = indexed_at as f64;
        let element = format!("{author_id}:{reply_id}");
        self.add_to_list(&key_parts, score, element.as_str()).await
    }

    /// Adds the post response to a Redis sorted set using the `indexed_at` timestamp as the score.
    pub async fn remove_from_post_replies(
        &self,
        parent_post_key_parts: &[&str; 2],
        author_id: &str,
        reply_id: &str,
    ) -> ModelResult<()> {
        let key_parts = [&POST_REPLIES_PER_POST_KEY_PARTS[..], parent_post_key_parts].concat();
        let element = format!("{author_id}:{reply_id}");
        self.remove_from_list(&key_parts, element.as_str()).await
    }

    /// Adds the post to a Redis sorted set of replies per author using the `indexed_at` timestamp as the score.
    pub async fn add_to_author_replies(&self, details: &PostDetails) -> ModelResult<()> {
        let key_parts = [
            &POST_REPLIES_PER_USER_KEY_PARTS[..],
            &[details.author.as_str()],
        ]
        .concat();
        let score = details.indexed_at as f64;
        self.add_to_list(&key_parts, score, details.id.as_str())
            .await
    }

    /// Adds the post to a Redis sorted set using the `indexed_at` timestamp as the score.
    pub async fn remove_from_author_replies(
        &self,
        author_id: &str,
        post_id: &str,
    ) -> ModelResult<()> {
        let key_parts = [&POST_REPLIES_PER_USER_KEY_PARTS[..], &[author_id]].concat();
        self.remove_from_list(&key_parts, post_id).await
    }

    /// Adds a bookmark to Redis sorted set using the `indexed_at` timestamp as the score.
    pub async fn add_to_bookmarks(
        &self,
        bookmark: &Bookmark,
        bookmarker_id: &str,
        post_id: &str,
        author_id: &str,
    ) -> ModelResult<()> {
        let key_parts = [&BOOKMARKS_USER_KEY_PARTS[..], &[bookmarker_id]].concat();
        let post_key = format!("{author_id}:{post_id}");
        let score = bookmark.indexed_at as f64;
        self.add_to_list(&key_parts, score, post_key.as_str()).await
    }

    /// Remove a bookmark from Redis sorted
    pub async fn remove_from_bookmarks(
        &self,
        bookmarker_id: &str,
        post_id: &str,
        author_id: &str,
    ) -> ModelResult<()> {
        let key_parts = [&BOOKMARKS_USER_KEY_PARTS[..], &[bookmarker_id]].concat();
        let post_key = format!("{author_id}:{post_id}");
        self.remove_from_list(&key_parts, &post_key).await
    }

    /// Adds the post to a Redis sorted set using the total engagement as the score.
    pub async fn add_to_engagement(
        &self,
        counts: &PostCounts,
        author_id: &str,
        post_id: &str,
    ) -> ModelResult<()> {
        let element = format!("{author_id}:{post_id}");
        let score = counts.tags + counts.replies + counts.reposts;
        let score = score as f64;

        Ok(trust_filter::add(
            &*self.cache,
            &POST_TOTAL_ENGAGEMENT_KEY_PARTS,
            &[(score, element.as_str())],
        )
        .await?)
    }

    /// Whether the post is in its author's replies, which holds every reply.
    pub async fn is_in_author_replies(&self, author_id: &str, post_id: &str) -> ModelResult<bool> {
        let key_parts = [&POST_REPLIES_PER_USER_KEY_PARTS[..], &[author_id]].concat();
        self.is_in_list(&key_parts, post_id).await
    }

    pub async fn remove_from_engagement(&self, author_id: &str, post_id: &str) -> ModelResult<()> {
        let post_key = format!("{author_id}:{post_id}");
        self.remove_from_list(&POST_TOTAL_ENGAGEMENT_KEY_PARTS, &post_key)
            .await
    }

    pub async fn update_engagement_score(
        &self,
        author_id: &str,
        post_id: &str,
        score_action: ScoreAction,
    ) -> ModelResult<()> {
        let post_key_slice = &[author_id, post_id];
        Ok(trust_filter::incr(
            &*self.cache,
            &POST_TOTAL_ENGAGEMENT_KEY_PARTS,
            post_key_slice,
            score_action,
        )
        .await?)
    }
}

/// Orders entries as one sorted set would: by score, ties by member, each
/// member once.
fn merge_scored(mut merged: Vec<(String, f64)>, order: &SortOrder) -> Vec<(String, f64)> {
    merged.sort_by(|x, y| {
        let ascending = x.1.total_cmp(&y.1).then_with(|| x.0.cmp(&y.0));
        match order {
            SortOrder::Ascending => ascending,
            SortOrder::Descending => ascending.reverse(),
        }
    });
    merged.dedup_by(|x, y| x.0 == y.0);
    merged
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_merge_scored_orders_like_one_sorted_set() {
        let entries = |list: &[(&str, f64)]| -> Vec<(String, f64)> {
            list.iter().map(|(m, s)| (m.to_string(), *s)).collect()
        };
        let global = entries(&[("a:1", 5.0), ("b:2", 3.0), ("c:3", 3.0)]);
        // The viewer's own posts, one of them already in the global list.
        let own = entries(&[("v:9", 4.0), ("b:2", 3.0)]);

        let both = [global, own].concat();
        let descending = merge_scored(both.clone(), &SortOrder::Descending);
        let expected = entries(&[("a:1", 5.0), ("v:9", 4.0), ("c:3", 3.0), ("b:2", 3.0)]);
        assert_eq!(descending, expected);

        let ascending = merge_scored(both, &SortOrder::Ascending);
        let mut expected = expected;
        expected.reverse();
        assert_eq!(ascending, expected);
    }

    #[test]
    fn test_from_reach_maps_every_reach_to_its_observer_source() {
        let observer = || "observer".to_string();
        let depth = WotDepth::new(3).expect("3 is a valid depth");
        let cases = [
            (
                StreamReach::Followers,
                StreamSource::Followers {
                    observer_id: observer(),
                },
            ),
            (
                StreamReach::Following,
                StreamSource::Following {
                    observer_id: observer(),
                },
            ),
            (
                StreamReach::Friends,
                StreamSource::Friends {
                    observer_id: observer(),
                },
            ),
            (
                StreamReach::Wot(depth),
                StreamSource::Wot {
                    observer_id: observer(),
                    depth,
                },
            ),
        ];

        for (reach, expected) in cases {
            let source = StreamSource::from_reach(observer(), reach);
            assert_eq!(source.get_observer(), Some("observer"));
            assert_eq!(source, expected);
        }
    }

    /// PostCollections is served from the graph only; no sorted set backs it.
    #[test]
    fn test_can_use_index_is_false_for_post_collections() {
        let source = StreamSource::PostCollections {
            author_id: "author".to_string(),
            post_id: "post".to_string(),
        };
        for sorting in [StreamSorting::Timeline, StreamSorting::TotalEngagement] {
            assert!(!can_use_index(&sorting, &source, &None, &None));
        }
    }

    /// `can_use_index` short-circuits to the Cypher path whenever a kind filter
    /// is set, regardless of which kind — kind-filtered queries route via Cypher
    /// where the kind-specific filter actually applies.
    ///
    /// We parametrize across the source/sorting combinations that *would*
    /// otherwise be index-eligible (per the match arms below the early-return)
    /// to lock in that the kind short-circuit wins over the index path.
    #[test]
    fn test_can_use_index_returns_false_for_any_kind_filter() {
        let kinds_to_test = [
            PostKind::Short,
            PostKind::Long,
            PostKind::Image,
            PostKind::Video,
            PostKind::Link,
            PostKind::File,
            PostKind::Collection,
        ];

        // Combinations that would normally return `true` when kind is None.
        let index_eligible_combos = [
            (StreamSorting::Timeline, StreamSource::All),
            (StreamSorting::TotalEngagement, StreamSource::All),
            (
                StreamSorting::Timeline,
                StreamSource::Author {
                    author_id: "author".to_string(),
                },
            ),
            (
                StreamSorting::Timeline,
                StreamSource::Bookmarks {
                    observer_id: "observer".to_string(),
                },
            ),
        ];

        for kind in &kinds_to_test {
            for (sorting, source) in &index_eligible_combos {
                for filter in [
                    KindFilter::Kind(*kind),
                    KindFilter::Exclude(vec![*kind]),
                    KindFilter::Locked,
                ] {
                    assert!(
                        !can_use_index(sorting, source, &None, &Some(filter.clone())),
                        "can_use_index({:?}, {:?}, None, Some({:?})) must return false",
                        sorting,
                        source,
                        filter
                    );
                }
            }
        }
    }

    /// Sanity counterpart: when no kind is set, `can_use_index` returns true
    /// for the index-eligible combinations. Locks in that the test above
    /// isn't passing because of a different bug elsewhere in the function.
    #[test]
    fn test_can_use_index_returns_true_for_no_kind_filter() {
        assert!(can_use_index(
            &StreamSorting::Timeline,
            &StreamSource::All,
            &None,
            &None,
        ));
    }
}
