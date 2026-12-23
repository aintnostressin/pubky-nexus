use super::store::TagStore;
use crate::db::kv::sorted_sets::{self, SORTED_PREFIX};
use crate::db::queries::get::get_tags;
use crate::models::create_zero_score_tuples;
use crate::models::error::ModelResult;
use crate::types::Pagination;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Under `Sorted:Tags:Label`: every label in use, all with the same score, so they sort by name.
const LABELS_KEY: &str = "Tags:Label";

/// What the prefix search does to a prefix before matching it against the stored labels. The
/// index holds every label as its writer folded it: the `pubky.app` rule lowercases every
/// letter, the `social/v1` rule only ASCII, so a label can hold a non-ASCII capital.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrefixFold {
    /// Lowercase the whole prefix with the Unicode rule, the `pubky.app` fold: a prefix written
    /// with a non-ASCII capital matches the labels stored in lowercase.
    Lowercase,
    /// Match the prefix as given: for a caller that already folded it as the labels it looks
    /// for were folded, so a non-ASCII capital matches a label that kept one.
    AsGiven,
}

/// Represents a single search result of a tag search
#[derive(Serialize, Deserialize, ToSchema, Default)]
pub struct TagSearch(String);

impl TagStore {
    /// Retrieves tags from the Neo4j graph and updates global sorted set
    pub async fn reindex_labels(&self) -> ModelResult<()> {
        let labels: Option<Vec<String>> = self.graph.fetch_key(get_tags(), "tag_labels").await?;
        self.add_labels(&labels.unwrap_or_default()).await
    }

    /// The labels starting with `prefix`, folded as `fold` says, in lexicographic order.
    pub async fn search_labels(
        &self,
        prefix: &str,
        fold: PrefixFold,
        pagination: &Pagination,
    ) -> ModelResult<Option<Vec<TagSearch>>> {
        let prefix = match fold {
            PrefixFold::Lowercase => prefix.to_lowercase(),
            PrefixFold::AsGiven => prefix.to_string(),
        };
        let min_inclusive = format!("[{prefix}");

        // We mark the end of the label prefix upper bound with the maximum possible Unicode code point
        // Any valid Unicode string will be lexicographically smaller than a string ending with this character
        let max_unicode_char = char::MAX;
        let max_exclusive = format!("({prefix}{max_unicode_char}");

        let labels = sorted_sets::get_lex_range(
            &*self.cache,
            SORTED_PREFIX,
            LABELS_KEY,
            &min_inclusive,
            &max_exclusive,
            pagination.skip,
            pagination.limit,
        )
        .await?;
        Ok(labels.map(|labels| labels.into_iter().map(TagSearch).collect()))
    }

    /// Adds the labels to the ones the search finds.
    pub async fn add_labels(&self, labels: &[String]) -> ModelResult<()> {
        let labels: Vec<(f64, &str)> = create_zero_score_tuples(labels);
        sorted_sets::put(&*self.cache, SORTED_PREFIX, LABELS_KEY, &labels, None).await?;
        Ok(())
    }

    /// Takes the label out of the ones the search finds.
    pub async fn remove_label(&self, label: &str) -> ModelResult<()> {
        sorted_sets::del(&*self.cache, SORTED_PREFIX, LABELS_KEY, &[label]).await?;
        Ok(())
    }
}
