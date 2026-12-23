use super::index::*;
use crate::db::get_redis_cache;
use crate::db::kv::RedisResult;
use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};
use sorted_sets::{SortOrder, SORTED_PREFIX};

/// A trait for operations involving Redis storage. Implement this trait for types that need to be stored
/// and retrieved from Redis with serialization and deserialization capabilities.
///
/// It reads and writes through the process-wide connection, for the watcher's retry queue and the
/// migrations. A model goes through its store instead, which is given its connection.
#[async_trait]
pub trait RedisOps: Serialize + DeserializeOwned + Send + Sync {
    /// Provides a prefix string for the Redis key.
    ///
    /// This method should return a prefix string that helps namespace the keys in Redis,
    /// preventing key collisions. The prefix is typically derived from the struct name.
    ///
    /// # Returns
    ///
    /// A `String` representing the prefix for Redis keys.
    async fn prefix() -> String {
        let type_name = std::any::type_name::<Self>();
        let struct_name = type_name.split("::").last().unwrap_or_default();

        // Insert ":" before each uppercase letter except the first one
        let mut prefixed_name = String::new();
        let chars = struct_name.chars().peekable();

        for c in chars {
            if c.is_uppercase() && !prefixed_name.is_empty() {
                prefixed_name.push(':');
            }
            prefixed_name.push(c);
        }

        prefixed_name
    }

    // ############################################################
    // ################# JSON related functions ###################
    // ############################################################

    /// Sets the data in Redis using the provided key parts.
    ///
    /// This method serializes the data and stores it in Redis under the key generated
    /// from the provided `key_parts`. It can also set an expiration time for the key if required.
    ///
    /// # Arguments
    ///
    /// * `key_parts` - A slice of string slices that represent the parts used to form the key under which the value is stored
    /// * `prefix` - An optional string representing the prefix for the Redis keys. If `Some(String)`, the prefix will be used
    /// * `expiration` - An optional `i64` specifying the TTL (in seconds) for the set. If `None`, no TTL will be set.
    ///
    /// # Errors
    ///
    /// Returns an error if the operation fails, such as if the Redis connection is unavailable.
    async fn put_index_json(
        &self,
        key_parts: &[&str],
        prefix: Option<String>,
        expiration: Option<i64>,
    ) -> RedisResult<()> {
        let prefix = prefix.unwrap_or(Self::prefix().await);
        json::put(
            &*get_redis_cache()?,
            &prefix,
            &key_parts.join(":"),
            self,
            None,
            expiration,
        )
        .await
    }

    /// Retrieves data from Redis using the provided key parts.
    ///
    /// This method deserializes the data stored under the key generated from the provided `key_parts` in Redis.
    /// If the key is not found, it returns `None`.
    ///
    /// # Arguments
    ///
    /// * `key_parts` - A slice of string slices that represent the parts used to form the key under which the value is stored.
    /// * `prefix` - An optional string representing the prefix for the Redis keys. If `Some(String)`, the prefix will be used
    ///
    /// # Returns
    ///
    /// An `Option<Self>` containing the deserialized data if found, or `None` if the key does not exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the operation fails, such as if the Redis connection is unavailable.
    async fn try_from_index_json(
        key_parts: &[&str],
        prefix: Option<String>,
    ) -> RedisResult<Option<Self>> {
        let prefix = prefix.unwrap_or(Self::prefix().await);
        json::get(&*get_redis_cache()?, &prefix, &key_parts.join(":"), None).await
    }

    /// Retrieves multiple JSON objects from Redis using the provided key parts.
    ///
    /// This method deserializes the data stored under the keys generated from the provided `key_parts_list` in Redis.
    /// It returns a vector of options, where each option corresponds to the existence of the key in Redis.
    ///
    /// # Arguments
    ///
    /// * `key_parts_list` - A slice of slices, where each inner slice contains string slices representing
    ///   the parts used to form the key under which the corresponding value is stored.
    ///
    /// # Returns
    ///
    /// A `Vec<Option<Self>>` containing the deserialized data if found, or `None` if a key does not exist.
    async fn try_from_index_multiple_json(
        key_parts_list: &[&[&str]],
    ) -> RedisResult<Vec<Option<Self>>> {
        let prefix = Self::prefix().await;
        let keys: Vec<String> = key_parts_list
            .iter()
            .map(|key_parts| key_parts.join(":"))
            .collect();

        json::get_multiple(&*get_redis_cache()?, &prefix, &keys, None).await
    }

    /// Removes multiple JSON objects from Redis using the provided key parts.
    ///
    /// This method deletes the data stored under the keys generated from the provided `key_parts_list` in Redis.
    /// It returns a result indicating success or failure.
    ///
    /// # Arguments
    ///
    /// * `key_parts_list` - A slice of slices, where each inner slice contains string slices representing
    ///   the parts used to form the key under which the corresponding value is stored.
    ///
    /// # Returns
    ///
    /// A `Result` indicating success or failure. If successful, all keys are removed from Redis.
    ///
    /// # Errors
    ///
    /// Returns an error if the operation fails, such as if the Redis connection is unavailable.
    async fn remove_from_index_multiple_json(key_parts_list: &[&[&str]]) -> RedisResult<()> {
        let prefix = Self::prefix().await;
        let keys: Vec<String> = key_parts_list
            .iter()
            .map(|key_parts| key_parts.join(":"))
            .collect();

        json::del_multiple(&*get_redis_cache()?, &prefix, &keys).await
    }

    // ############################################################
    // ########### SORTED SET related functions ###################
    // ############################################################

    /// Checks if a member exists in a Redis sorted set and retrieves its score if it exists.
    ///
    /// This method checks if a specific member is present in the Redis sorted set stored under the key
    /// generated from the provided `key_parts`. If the member is found, it returns its score.
    ///
    /// # Arguments
    ///
    /// * `key_parts` - A slice of string slices that represent the parts used to form the key under which the sorted set is stored.
    /// * `member` - A slice of string slices that represent the parts used to form the key identifying the member within the sorted set.
    async fn check_sorted_set_member(
        prefix: Option<&str>,
        key_parts: &[&str],
        member: &[&str],
    ) -> RedisResult<Option<isize>> {
        let prefix = prefix.unwrap_or(SORTED_PREFIX);
        let key = key_parts.join(":");
        let member_key = member.join(":");
        sorted_sets::check_member(&*get_redis_cache()?, prefix, &key, &member_key).await
    }

    /// Adds elements to a Redis sorted set using the provided key parts.
    ///
    /// This method adds elements to a Redis sorted set under the key generated from the provided `key_parts`.
    /// The elements are associated with scores, which determine their order in the set.
    ///
    /// # Arguments
    ///
    /// * `key_parts` - A slice of string slices that represent the parts used to form the key under which the sorted set is stored.
    /// * `elements` - A slice of tuples where each tuple contains a reference to a string slice representing
    ///                the element and a f64 representing the score of the element.
    /// * `prefix` - An optional string representing the prefix for the Redis keys. If `Some(String)`, the prefix will be used
    /// * `expiration` - An optional `i64` specifying the TTL (in seconds) for the set. If `None`, no TTL will be set.
    ///
    /// # Errors
    ///
    /// Returns an error if the operation fails, such as if the Redis connection is unavailable.
    async fn put_index_sorted_set(
        key_parts: &[&str],
        elements: &[(f64, &str)],
        prefix: Option<&str>,
        expiration: Option<i64>,
    ) -> RedisResult<()> {
        let prefix = prefix.unwrap_or(SORTED_PREFIX);
        let key = key_parts.join(":");
        // Store the elements in the Redis sorted set
        sorted_sets::put(&*get_redis_cache()?, prefix, &key, elements, expiration).await
    }

    /// Removes elements from a Redis sorted set using the provided key parts.
    ///
    /// This method removes the specified elements from the Redis sorted set identified by the key generated
    /// from the provided `key_parts`.
    ///
    /// # Arguments
    ///
    /// * `prefix` - An optional string representing the prefix for the Redis keys. If `Some(String)`, the prefix will be used
    /// * `key_parts` - A slice of string slices that represent the parts used to form the key under which the sorted set is stored.
    /// * `items` - A slice of string slices representing the elements to be removed from the sorted set.
    ///
    /// # Errors
    ///
    /// Returns an error if the operation fails, such as if the Redis connection is unavailable.
    async fn remove_from_index_sorted_set(
        prefix: Option<&str>,
        key_parts: &[&str],
        items: &[&str],
    ) -> RedisResult<()> {
        if items.is_empty() {
            return Ok(());
        }

        let prefix = prefix.unwrap_or(SORTED_PREFIX);
        // Create the key by joining the key parts
        let key = key_parts.join(":");
        // Call the sorted_sets::del function to remove the items from the sorted set
        sorted_sets::del(&*get_redis_cache()?, prefix, &key, items).await
    }

    /// Retrieves a range of elements from a Redis sorted set using the provided key parts.
    ///
    /// This method fetches elements from a Redis sorted set stored under the key generated from the provided `key_parts`.
    /// The range is defined by `skip` and `limit` parameters.
    ///
    /// # Arguments
    ///
    /// * `key_parts` - A slice of string slices that represent the parts used to form the key under which the sorted set is stored.
    /// * `start` - An optional value representing the beginning of the stream timeframe or score. If `None`, no lower bound is applied.
    /// * `end` - An optional value representing the end of the stream timeframe or score. If `None`, no upper bound is applied.
    /// * `skip` - An optional number of elements to skip (useful for pagination).
    /// * `limit` - An optional number of elements to return (useful for pagination).
    /// * `prefix` - An optional string representing the prefix for the Redis keys. If `Some(String)`, the prefix will be used
    ///
    /// # Returns
    ///
    /// Returns a vector of tuples containing the elements and their scores if they exist, or an empty vector if no matching elements are found.
    ///
    /// # Errors
    ///
    /// Returns an error if the operation fails, such as if the Redis connection is unavailable.
    async fn try_from_index_sorted_set(
        key_parts: &[&str],
        start: Option<f64>,
        end: Option<f64>,
        skip: Option<usize>,
        limit: Option<usize>,
        sorting: SortOrder,
        prefix: Option<&str>,
    ) -> RedisResult<Option<Vec<(String, f64)>>> {
        let key = key_parts.join(":");
        let prefix = prefix.unwrap_or("Sorted");

        sorted_sets::get_range(
            &*get_redis_cache()?,
            prefix,
            &key,
            end,
            start,
            skip,
            limit,
            sorting,
        )
        .await
    }
}
