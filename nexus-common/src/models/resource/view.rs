use neo4rs::Row;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{ResourceDetails, ResourceStore};
use crate::db::queries;
use crate::models::error::ModelResult;
use crate::models::tag::store::tag_details_from_row;
use crate::models::tag::{TagDetails, TagPage};

#[derive(Debug, Serialize, Deserialize, Default, ToSchema)]
pub struct ResourceView {
    pub details: ResourceDetails,
    pub tags: Vec<TagDetails>,
    pub taggers_count: usize,
    /// Live posts replying to, embedding and collecting the resource, read only with
    /// [`ReferenceCounts::Read`] and `0` otherwise. Not serialized: `/v0` is frozen and serves
    /// this view as it is, so the counts reach a client only through the `/v1` view and
    /// envelope, which copy them.
    #[serde(skip)]
    pub replies_count: usize,
    #[serde(skip)]
    pub embeds_count: usize,
    #[serde(skip)]
    pub collections_count: usize,
}

/// Whether a resource view reads the counts of the live posts that reference the resource.
/// Each count walks every post edge of the resource, so a reader that serves no count, as
/// `/v0`, skips them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReferenceCounts {
    /// Read the counts into the view.
    Read,
    /// Leave them `0`, and read nothing for them.
    Skip,
}

impl ResourceView {
    /// A `resource_view` row as a view: `None` when `details` is null, the
    /// resource being missing. `taggers_count` sums the listed labels' tagger
    /// counts.
    fn from_row(row: &Row) -> ModelResult<Option<Self>> {
        let Some(details) = row.get::<Option<ResourceDetails>>("details")? else {
            return Ok(None);
        };
        let tags = tag_details_from_row(row)?;
        let taggers_count = tags.iter().map(|tag| tag.taggers_count).sum();
        Ok(Some(Self {
            details,
            tags,
            taggers_count,
            replies_count: row.get::<i64>("replies_count").unwrap_or(0) as usize,
            embeds_count: row.get::<i64>("embeds_count").unwrap_or(0) as usize,
            collections_count: row.get::<i64>("collections_count").unwrap_or(0) as usize,
        }))
    }
}

impl ResourceStore {
    /// A resource's details, a page of its tags and the reference counts `counts` asks for, in
    /// one graph read. The tags are paged as user and post tags are. Returns `None` only when
    /// the resource does not exist.
    pub async fn view(
        &self,
        resource_id: &str,
        page: TagPage,
        viewer_id: Option<&str>,
        counts: ReferenceCounts,
    ) -> ModelResult<Option<ResourceView>> {
        let (skip_tags, limit_tags, limit_taggers) = page.bounds();
        let query = queries::get::resource_view(
            resource_id,
            viewer_id,
            skip_tags,
            limit_tags,
            limit_taggers,
            counts == ReferenceCounts::Read,
        );
        match self.graph.fetch_row(query).await? {
            Some(row) => ResourceView::from_row(&row),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use neo4rs::{BoltList, BoltNull, BoltType};
    use std::collections::HashMap;

    fn view_row(details: BoltType, tags: Vec<BoltType>) -> Row {
        let fields = BoltList::from(vec![BoltType::from("details"), BoltType::from("tags")]);
        let data = BoltList::from(vec![details, BoltType::from(tags)]);
        Row::new(fields, data)
    }

    /// A tag entry: `taggers` is the capped preview, `taggers_count` the full count.
    fn tag(label: &str, taggers: &[&str], taggers_count: i64, tag_uri: Option<&str>) -> BoltType {
        BoltType::from(HashMap::from([
            ("label", BoltType::from(label)),
            ("taggers", BoltType::from(taggers.to_vec())),
            ("taggers_count", BoltType::from(taggers_count)),
            ("tag_uri", BoltType::from(tag_uri)),
        ]))
    }

    #[test]
    fn a_missing_resource_has_no_view() {
        let row = view_row(BoltType::Null(BoltNull), Vec::new());
        assert!(ResourceView::from_row(&row).unwrap().is_none());
    }

    #[test]
    fn a_view_sums_the_listed_tagger_counts_and_flags_the_viewer() {
        let details = BoltType::from(HashMap::from([
            ("id", BoltType::from("450a72e3da164bfc3ac5f4056f9e5c7c")),
            ("uri", BoltType::from("https://example.com/article")),
            ("scheme", BoltType::from("https")),
            ("indexed_at", BoltType::from(1_724_134_095_000_i64)),
        ]));
        let row = view_row(
            details,
            vec![
                // The preview lists one of bitcoin's two taggers
                tag(
                    "bitcoin",
                    &["alice"],
                    2,
                    Some("pubky://alice/pub/mapky/tags/T1"),
                ),
                tag("interesting", &["alice"], 1, None),
            ],
        );

        let view = ResourceView::from_row(&row)
            .unwrap()
            .expect("the resource exists");

        assert_eq!(view.details.uri, "https://example.com/article");
        assert_eq!(view.taggers_count, 3);
        let flags: Vec<bool> = view.tags.iter().map(|tag| tag.relationship).collect();
        assert_eq!(flags, [true, false]);
    }
}
