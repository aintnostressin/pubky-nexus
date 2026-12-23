use super::{TagDetails, Taggers};
use crate::db::graph::Query;
use crate::db::kv::{sets, sorted_sets, RedisResult, ScoreAction, SortOrder};
use crate::db::{get_neo4j_graph, get_redis_cache, queries, Cache, Graph, OperationOutcome};
use crate::models::error::ModelResult;
use crate::types::{Pagination, WotDepth};
use neo4rs::Row;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{error, warn};

/// Under `Sorted:Users:Tag:{user_id}`: a user's labels, scored by their taggers.
pub const USER_TAGS_KEY_PARTS: [&str; 2] = ["Users", "Tag"];
/// Under `Sorted:Posts:Tag:{author_id}:{post_id}`: a post's labels, scored by their taggers.
pub const POST_TAGS_KEY_PARTS: [&str; 2] = ["Posts", "Tag"];
/// `User:Taggers:{user_id}:{label}` is the set of those who put the label on the user.
pub(crate) const USER_TAGGERS_PREFIX: &str = "User:Taggers";
/// `Post:Taggers:{author_id}:{post_id}:{label}` is the set of those who put the label on the post.
const POST_TAGGERS_PREFIX: &str = "Post:Taggers";

// TTL, 3HR
const TRUSTED_TAGS_TTL: i64 = 3 * 60 * 60;

/// Upper bound on caller-supplied tag/tagger page sizes, so an absurd `limit`
/// can't force an unbounded fan-out (mirrors the stream limit cap).
const MAX_TAG_PAGE: usize = 100;

/// The taggers of a label, and the address of the viewer's tag file for it.
pub type TaggersTuple = (Taggers, Option<String>);

/// What a tag is on. A tag on a resource is not here: it keeps no index, see
/// [`TagResource`](crate::models::resource::tag::TagResource).
#[derive(Clone, Copy, Debug)]
pub enum Tagged<'a> {
    User(&'a str),
    Post {
        author_id: &'a str,
        post_id: &'a str,
    },
}

impl<'a> Tagged<'a> {
    pub fn post(author_id: &'a str, post_id: &'a str) -> Self {
        Self::Post { author_id, post_id }
    }

    fn key(self) -> String {
        match self {
            Self::User(user_id) => user_id.to_string(),
            Self::Post { author_id, post_id } => format!("{author_id}:{post_id}"),
        }
    }

    /// Reads the tags, with the viewer's tag address on each.
    fn tags_query(self, viewer_id: Option<&str>) -> Query {
        match self {
            Self::User(user_id) => queries::get::user_tags(user_id, viewer_id),
            Self::Post { author_id, post_id } => {
                queries::get::post_tags(author_id, post_id, viewer_id)
            }
        }
    }

    /// Reads the viewer's tag addresses (`label`, `uri`) for the labels.
    fn viewer_tag_uris_query(self, viewer_id: &str, labels: Vec<String>) -> Query {
        match self {
            Self::User(user_id) => queries::get::viewer_user_tag_uris(user_id, viewer_id, labels),
            Self::Post { author_id, post_id } => {
                queries::get::viewer_post_tag_uris(author_id, post_id, viewer_id, labels)
            }
        }
    }
}

/// The page of a tag list, and how many taggers to list per tag.
#[derive(Clone, Copy, Debug, Default)]
pub struct TagPage {
    pub skip_tags: Option<usize>,
    pub limit_tags: Option<usize>,
    pub limit_taggers: Option<usize>,
}

impl TagPage {
    /// `skip_tags`/`limit_tags`/`limit_taggers`, which default to 0 / 5 / 5. Both limits are
    /// capped at `MAX_TAG_PAGE`.
    pub(crate) fn bounds(self) -> (usize, usize, usize) {
        (
            self.skip_tags.unwrap_or(0),
            self.limit_tags.unwrap_or(5).min(MAX_TAG_PAGE),
            self.limit_taggers.unwrap_or(5).min(MAX_TAG_PAGE),
        )
    }
}

/// The page of a label's taggers: `skip`/`limit` default to 0 / 40, and the
/// limit is capped at `MAX_TAG_PAGE`.
pub(crate) fn taggers_page(pagination: &Pagination) -> (usize, usize) {
    (
        pagination.skip.unwrap_or(0),
        pagination.limit.unwrap_or(40).min(MAX_TAG_PAGE),
    )
}

/// The `tags` column of a tag query row, for a target that exists.
pub(crate) fn tag_details_from_row(row: &Row) -> ModelResult<Vec<TagDetails>> {
    // A decode failure on an existing target is a real error, not a
    // "not found": surface it instead of masking it as `None`.
    let mut tags = row.get::<Vec<TagDetails>>("tags")?;
    // The queries return only `tag_uri`
    for tag in &mut tags {
        tag.relationship = tag.tag_uri.is_some();
    }
    Ok(tags)
}

/// Where the cache keeps one list of tags: a sorted set of its labels, each scored by how many
/// taggers it has, and for each label the set of its taggers.
struct TagIndex {
    labels_prefix: &'static str,
    labels_key: String,
    taggers_prefix: &'static str,
    /// The part of the taggers' keys before the label
    taggers_key: String,
    expiration: Option<i64>,
}

impl TagIndex {
    /// Everyone's tags, kept by the watcher.
    fn of(tagged: Tagged) -> Self {
        let key = tagged.key();
        let (labels_key_parts, taggers_prefix) = match tagged {
            Tagged::User(_) => (USER_TAGS_KEY_PARTS, USER_TAGGERS_PREFIX),
            Tagged::Post { .. } => (POST_TAGS_KEY_PARTS, POST_TAGGERS_PREFIX),
        };
        Self {
            labels_prefix: sorted_sets::SORTED_PREFIX,
            labels_key: format!("{}:{key}", labels_key_parts.join(":")),
            taggers_prefix,
            taggers_key: key,
            expiration: None,
        }
    }

    /// The tags on a user by those the viewer trusts, cached when they are first asked for.
    /// The viewer is left out of the taggers.
    fn trusted(user_id: &str, viewer_id: &str) -> Self {
        let key = format!("{viewer_id}:{user_id}");
        Self {
            labels_prefix: "Cache:Sorted",
            labels_key: format!("{}:{key}", USER_TAGS_KEY_PARTS.join(":")),
            taggers_prefix: "Cache:User:Taggers",
            taggers_key: key,
            expiration: Some(TRUSTED_TAGS_TTL),
        }
    }

    fn label_key(&self, label: &str) -> String {
        format!("{}:{label}", self.taggers_key)
    }
}

/// Reads and writes the tags on users and posts: the `TAGGED` edges in the [`Graph`] and, in the
/// [`Cache`], their labels and taggers, the hot tags and the labels of the tag search.
#[derive(Clone)]
pub struct TagStore {
    pub(super) graph: Arc<dyn Graph>,
    pub(super) cache: Arc<dyn Cache>,
}

impl TagStore {
    pub fn new(graph: Arc<dyn Graph>, cache: Arc<dyn Cache>) -> Self {
        Self { graph, cache }
    }

    /// Over the process-wide connections, for the callers that are given no store.
    pub fn process_wide() -> ModelResult<Self> {
        Ok(Self::new(get_neo4j_graph()?, get_redis_cache()?))
    }

    /// The tags on a user: by those the viewer trusts if both `viewer_id` and `depth` are given,
    /// else everyone's.
    pub async fn user_tags(
        &self,
        user_id: &str,
        viewer_id: Option<&str>,
        depth: Option<WotDepth>,
        page: TagPage,
    ) -> ModelResult<Option<Vec<TagDetails>>> {
        match (viewer_id, depth) {
            (Some(viewer_id), Some(depth)) => {
                self.trusted_user_tags(user_id, viewer_id, depth, page)
                    .await
            }
            _ => self.tags(Tagged::User(user_id), viewer_id, page).await,
        }
    }

    /// Everyone's tags on the target, with the viewer's tag address on each. `None` if there is
    /// no such target. A miss is answered from the graph with every tag, whatever the page, and
    /// cached.
    pub async fn tags(
        &self,
        tagged: Tagged<'_>,
        viewer_id: Option<&str>,
        page: TagPage,
    ) -> ModelResult<Option<Vec<TagDetails>>> {
        let index = TagIndex::of(tagged);
        if let Some(tags) = self.get_from_index(&index, viewer_id, page).await? {
            let tags = tags
                .into_iter()
                .map(|(tag, is_viewer_tagger)| (tag, Some(is_viewer_tagger)))
                .collect();
            return Ok(Some(
                self.with_viewer_tag_uris(tagged, viewer_id, tags).await?,
            ));
        }
        let tags = self.fetch_tags(tagged.tags_query(viewer_id)).await?;
        if let Some(tags) = &tags {
            self.put_to_index(&index, tags).await?;
        }
        Ok(tags)
    }

    /// The tags on a user by those within `depth` of the viewer's Web of Trust, cached for
    /// [`TRUSTED_TAGS_TTL`]. `None` if there is no such user.
    async fn trusted_user_tags(
        &self,
        user_id: &str,
        viewer_id: &str,
        depth: WotDepth,
        page: TagPage,
    ) -> ModelResult<Option<Vec<TagDetails>>> {
        let index = TagIndex::trusted(user_id, viewer_id);
        if let Some(tags) = self.get_from_index(&index, None, page).await? {
            // The trusted taggers leave the viewer out, so ask everyone's taggers instead. A
            // missing set can't tell.
            let everyone = TagIndex::of(Tagged::User(user_id));
            let keys: Vec<String> = tags
                .iter()
                .map(|(tag, _)| everyone.label_key(&tag.label))
                .collect();
            let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
            let membership = sets::check_member_multiple_sets(
                &*self.cache,
                everyone.taggers_prefix,
                &keys,
                viewer_id,
            )
            .await?;
            let tags = tags
                .into_iter()
                .zip(membership)
                .map(|((tag, _), (exists, is_member))| (tag, exists.then_some(is_member)))
                .collect();
            return Ok(Some(
                self.with_viewer_tag_uris(Tagged::User(user_id), Some(viewer_id), tags)
                    .await?,
            ));
        }
        let query = queries::get::get_viewer_trusted_network_tags(user_id, viewer_id, depth);
        let tags = self.fetch_tags(query).await?;
        // Don't cache an empty result: avoids an empty index write and a stale-empty window if
        // a trusted tagger tags this user later.
        if let Some(tags) = tags.as_ref().filter(|tags| !tags.is_empty()) {
            self.put_to_index(&index, tags).await?;
        }
        Ok(tags)
    }

    /// Tags on a post filtered through the viewer's Web of Trust (graph-only,
    /// uncached). Returns `None` only when the post does not exist; a post with
    /// no trusted-network tags returns `Some(vec![])`. The WoT filter already
    /// bounds the labels to the viewer's trusted taggers, so by default the full
    /// trusted set is returned (`limit_tags` defaults to `MAX_TAG_PAGE`) — this
    /// keeps a trusted moderation tag from being paginated out by tagger count.
    pub async fn trusted_post_tags(
        &self,
        author_id: &str,
        post_id: &str,
        viewer_id: &str,
        depth: WotDepth,
        page: TagPage,
    ) -> ModelResult<Option<Vec<TagDetails>>> {
        let (skip_tags, limit_tags, limit_taggers) = TagPage {
            limit_tags: page.limit_tags.or(Some(MAX_TAG_PAGE)),
            ..page
        }
        .bounds();
        let query = queries::get::get_viewer_trusted_network_post_tags(
            author_id,
            post_id,
            viewer_id,
            depth,
            skip_tags,
            limit_tags,
            limit_taggers,
        );
        self.fetch_tags(query).await
    }

    /// Everyone's tags on the target as the cache has them, with no viewer's address. `None` if
    /// it has none.
    pub async fn cached_tags(
        &self,
        tagged: Tagged<'_>,
        page: TagPage,
    ) -> ModelResult<Option<Vec<TagDetails>>> {
        let tags = self
            .get_from_index(&TagIndex::of(tagged), None, page)
            .await?;
        Ok(tags.map(|tags| tags.into_iter().map(|(tag, _)| tag).collect()))
    }

    /// Those who put `label` on the target, and the viewer's tag address for it.
    pub async fn taggers(
        &self,
        tagged: Tagged<'_>,
        label: &str,
        viewer_id: Option<&str>,
        pagination: Pagination,
    ) -> ModelResult<TaggersTuple> {
        let taggers = self
            .get_taggers(&TagIndex::of(tagged), label, &pagination)
            .await?;
        let tag_uri = match viewer_id {
            Some(viewer_id) => {
                let is_viewer_tagger = self.is_tagger(tagged, label, viewer_id).await?;
                self.viewer_tag_uri(tagged, viewer_id, label, Some(is_viewer_tagger))
                    .await?
            }
            None => None,
        };
        Ok((taggers, tag_uri))
    }

    /// Those the viewer trusts who put `label` on the user, and the viewer's tag address for it.
    /// Read from what [`Self::user_tags`] cached for the viewer: there are none until it did.
    pub async fn trusted_taggers(
        &self,
        user_id: &str,
        label: &str,
        viewer_id: &str,
        pagination: Pagination,
    ) -> ModelResult<TaggersTuple> {
        let trusted = TagIndex::trusted(user_id, viewer_id);
        let taggers = self.get_taggers(&trusted, label, &pagination).await?;
        // The trusted taggers leave the viewer out, so ask everyone's taggers instead. A missing
        // set can't tell.
        let user = Tagged::User(user_id);
        let (exists, is_member) = self.check_tagger(user, label, viewer_id).await?;
        let tag_uri = self
            .viewer_tag_uri(user, viewer_id, label, exists.then_some(is_member))
            .await?;
        Ok((taggers, tag_uri))
    }

    /// Whether `user_id` is in the set of those who put `label` on the target. Asks the cache
    /// only.
    pub async fn is_tagger(
        &self,
        tagged: Tagged<'_>,
        label: &str,
        user_id: &str,
    ) -> ModelResult<bool> {
        Ok(self.check_tagger(tagged, label, user_id).await?.1)
    }

    /// Whether the cache has anyone who put `label` on the target.
    pub async fn has_taggers(&self, tagged: Tagged<'_>, label: &str) -> ModelResult<bool> {
        let one = Pagination {
            limit: Some(1),
            ..Default::default()
        };
        let taggers = self.get_taggers(&TagIndex::of(tagged), label, &one).await?;
        Ok(!taggers.is_empty())
    }

    /// Writes the edge to the graph. `tag_uri` is the address of the tag's file. An edge written
    /// again keeps the time it was first indexed.
    pub async fn put_to_graph(
        &self,
        tagger_id: &str,
        tagged: Tagged<'_>,
        tag_id: &str,
        tag_uri: &str,
        label: &str,
        indexed_at: i64,
    ) -> ModelResult<OperationOutcome> {
        let query = match tagged {
            Tagged::User(user_id) => queries::put::create_user_tag(
                tagger_id, user_id, tag_id, tag_uri, label, indexed_at,
            ),
            Tagged::Post { author_id, post_id } => queries::put::create_post_tag(
                tagger_id, author_id, post_id, tag_id, tag_uri, label, indexed_at,
            ),
        };
        Ok(self.graph.run_operation(query).await?)
    }

    /// What the tagger's tag is on, as [`queries::get::get_tag_target`] returns it. `None` if
    /// there is no such tag.
    pub async fn target(&self, tagger_id: &str, tag_id: &str) -> ModelResult<Option<Row>> {
        let query = queries::get::get_tag_target(tagger_id, tag_id);
        Ok(self.graph.fetch_row(query).await?)
    }

    /// Deletes the tagger's tag, whatever it is on.
    pub async fn del_from_graph(&self, tagger_id: &str, tag_id: &str) -> ModelResult<()> {
        let query = queries::del::delete_tag(tagger_id, tag_id);
        self.graph.fetch_row(query).await?;
        Ok(())
    }

    /// Adds to, or takes from, how many taggers the target's label has.
    pub async fn update_label_score(
        &self,
        tagged: Tagged<'_>,
        label: &str,
        action: ScoreAction,
    ) -> ModelResult<()> {
        let index = TagIndex::of(tagged);
        sorted_sets::put_score(
            &*self.cache,
            index.labels_prefix,
            &index.labels_key,
            label,
            action,
        )
        .await?;
        Ok(())
    }

    /// Adds the tagger to those who put `label` on the target.
    pub async fn add_tagger(
        &self,
        tagged: Tagged<'_>,
        label: &str,
        tagger_id: &str,
    ) -> ModelResult<()> {
        let index = TagIndex::of(tagged);
        let key = index.label_key(label);
        sets::put(&*self.cache, index.taggers_prefix, &key, &[tagger_id], None).await?;
        Ok(())
    }

    /// Takes the tagger out of those who put `label` on the target.
    pub async fn remove_tagger(
        &self,
        tagged: Tagged<'_>,
        label: &str,
        tagger_id: &str,
    ) -> ModelResult<()> {
        let index = TagIndex::of(tagged);
        let key = index.label_key(label);
        sets::del(&*self.cache, index.taggers_prefix, &key, &[tagger_id]).await?;
        Ok(())
    }

    /// Writes the target's labels and taggers to the cache from the graph.
    pub async fn reindex(&self, tagged: Tagged<'_>) -> ModelResult<()> {
        match self.fetch_tags(tagged.tags_query(None)).await? {
            Some(tags) => self.put_to_index(&TagIndex::of(tagged), &tags).await?,
            None => error!("{} Could not found tags in the graph", tagged.key()),
        }
        Ok(())
    }

    /// Runs a tag query and parses the `exists`/`tags` row shape shared by the
    /// global and Web-of-Trust tag queries.
    async fn fetch_tags(&self, query: Query) -> ModelResult<Option<Vec<TagDetails>>> {
        match self.graph.fetch_row(query).await? {
            Some(row) if row.get("exists").unwrap_or(false) => {
                Ok(Some(tag_details_from_row(&row)?))
            }
            _ => Ok(None),
        }
    }

    /// The page of tags in the index, each with whether `viewer_id` is one of its taggers. `None`
    /// if the index has no such list.
    async fn get_from_index(
        &self,
        index: &TagIndex,
        viewer_id: Option<&str>,
        page: TagPage,
    ) -> RedisResult<Option<Vec<(TagDetails, bool)>>> {
        let (skip_tags, limit_tags, limit_taggers) = page.bounds();
        let Some(mut labels) = sorted_sets::get_range(
            &*self.cache,
            index.labels_prefix,
            &index.labels_key,
            None,
            None,
            Some(skip_tags),
            Some(limit_tags),
            SortOrder::Descending,
        )
        .await?
        else {
            return Ok(None);
        };
        // TODO: Temporal fix. Should it delete SORTED SET value if score is 0?
        labels.retain(|(_, score)| *score >= 1.0);
        // The index exist but did not match the requested filters
        if labels.is_empty() {
            return Ok(Some(Vec::new()));
        }

        let keys: Vec<String> = labels
            .iter()
            .map(|(label, _)| index.label_key(label))
            .collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        let taggers = sets::get_multiple_sets(
            &*self.cache,
            index.taggers_prefix,
            &keys,
            viewer_id,
            Some(limit_taggers),
        )
        .await?;
        Ok(Some(TagDetails::from_index(labels, taggers)))
    }

    async fn put_to_index(&self, index: &TagIndex, tags: &[TagDetails]) -> RedisResult<()> {
        let (tag_scores, (labels, taggers)) = TagDetails::process_tag_details(tags);
        sorted_sets::put(
            &*self.cache,
            index.labels_prefix,
            &index.labels_key,
            &tag_scores,
            index.expiration,
        )
        .await?;

        let taggers: Vec<&[&str]> = taggers.iter().map(Vec::as_slice).collect();
        sets::put_multiple_sets(
            &*self.cache,
            index.taggers_prefix,
            &[&index.taggers_key],
            &labels,
            &taggers,
            index.expiration,
        )
        .await
    }

    async fn get_taggers(
        &self,
        index: &TagIndex,
        label: &str,
        pagination: &Pagination,
    ) -> RedisResult<Taggers> {
        let (skip, limit) = taggers_page(pagination);
        let key = index.label_key(label);
        let taggers = sets::get_range(
            &*self.cache,
            index.taggers_prefix,
            &key,
            Some(skip),
            Some(limit),
        )
        .await?;
        Ok(taggers.unwrap_or_default())
    }

    /// Whether the cache has a set of those who put `label` on the target, and whether `user_id`
    /// is in it.
    async fn check_tagger(
        &self,
        tagged: Tagged<'_>,
        label: &str,
        user_id: &str,
    ) -> RedisResult<(bool, bool)> {
        let index = TagIndex::of(tagged);
        let key = index.label_key(label);
        sets::check_member(&*self.cache, index.taggers_prefix, &key, user_id).await
    }

    /// Sets the viewer's stored tag address on each tag, given what the
    /// index says about the viewer (see [`Self::flagged_viewer_tag_uris`]).
    async fn with_viewer_tag_uris(
        &self,
        tagged: Tagged<'_>,
        viewer_id: Option<&str>,
        tags: Vec<(TagDetails, Option<bool>)>,
    ) -> ModelResult<Vec<TagDetails>> {
        let mut uris = match viewer_id {
            Some(viewer_id) => {
                let labels = tags
                    .iter()
                    .map(|(tag, is_viewer_tagger)| (tag.label.clone(), *is_viewer_tagger))
                    .collect();
                self.flagged_viewer_tag_uris(tagged, viewer_id, labels)
                    .await?
            }
            None => HashMap::new(),
        };
        Ok(tags
            .into_iter()
            .map(|(mut tag, _)| {
                tag.tag_uri = uris.remove(&tag.label);
                tag.relationship = tag.tag_uri.is_some();
                tag
            })
            .collect())
    }

    /// The viewer's stored tag address for one label, given what the index says about the viewer
    /// (see [`Self::flagged_viewer_tag_uris`]).
    async fn viewer_tag_uri(
        &self,
        tagged: Tagged<'_>,
        viewer_id: &str,
        label: &str,
        is_viewer_tagger: Option<bool>,
    ) -> ModelResult<Option<String>> {
        let labels = vec![(label.to_string(), is_viewer_tagger)];
        let mut uris = self
            .flagged_viewer_tag_uris(tagged, viewer_id, labels)
            .await?;
        Ok(uris.remove(label))
    }

    /// The viewer's stored tag address per label, read from the graph only for the labels
    /// the index doesn't rule out. Each label comes with what the index says:
    /// - `Some(true)`: the viewer is a tagger. A missing address is logged as a cache drift.
    /// - `Some(false)`: the viewer isn't a tagger, so no graph read.
    /// - `None`: the index can't tell (its set is missing), so the graph decides.
    ///
    /// One graph read for all the labels; none if every label is ruled out.
    async fn flagged_viewer_tag_uris(
        &self,
        tagged: Tagged<'_>,
        viewer_id: &str,
        labels: Vec<(String, Option<bool>)>,
    ) -> ModelResult<HashMap<String, String>> {
        let to_read = labels
            .iter()
            .filter(|(_, is_viewer_tagger)| *is_viewer_tagger != Some(false))
            .map(|(label, _)| label.clone())
            .collect();
        let uris = self.viewer_tag_uris(tagged, viewer_id, to_read).await?;
        for (label, is_viewer_tagger) in &labels {
            if *is_viewer_tagger == Some(true) && !uris.contains_key(label) {
                warn!(
                    "Index flags viewer {viewer_id} on {}:{label}, but the graph has no tag address",
                    tagged.key()
                );
            }
        }
        Ok(uris)
    }

    /// The viewer's stored tag address on the target, per label. Labels the viewer hasn't
    /// tagged, or whose edge has no address, are left out. No graph read for no labels.
    async fn viewer_tag_uris(
        &self,
        tagged: Tagged<'_>,
        viewer_id: &str,
        labels: Vec<String>,
    ) -> ModelResult<HashMap<String, String>> {
        if labels.is_empty() {
            return Ok(HashMap::new());
        }
        // The queries drop null addresses, so a decode failure is a real error:
        // surface it instead of reading it as "untagged".
        self.graph
            .fetch_all_rows(tagged.viewer_tag_uris_query(viewer_id, labels))
            .await?
            .into_iter()
            .map(|row| Ok((row.get("label")?, row.get("uri")?)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tag_page_defaults_and_caps() {
        let bounds = |skip_tags, limit_tags, limit_taggers| {
            TagPage {
                skip_tags,
                limit_tags,
                limit_taggers,
            }
            .bounds()
        };
        assert_eq!(bounds(None, None, None), (0, 5, 5));
        assert_eq!(bounds(Some(3), Some(7), Some(500)), (3, 7, 100));
        assert_eq!(bounds(None, Some(500), Some(9)), (0, 100, 9));
    }

    #[test]
    fn taggers_page_defaults_and_caps() {
        assert_eq!(taggers_page(&Pagination::default()), (0, 40));
        for (limit, page) in [(7, (3, 7)), (500, (3, 100))] {
            let pagination = Pagination {
                skip: Some(3),
                limit: Some(limit),
                ..Default::default()
            };
            assert_eq!(taggers_page(&pagination), page);
        }
    }
}
