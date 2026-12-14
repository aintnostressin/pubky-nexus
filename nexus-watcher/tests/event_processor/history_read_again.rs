//! A history can be read again: cursors do not hold across homeservers, so the watcher may be
//! handed events it has handled before. When the history holds a DEL of an object that was
//! written again after it, the DEL removes the object and the PUT after it adds it back.
//!
//! The follow and tag notifications the two events wrote the first time are kept as they are,
//! their time included: the followee, the author and the tagged user are told nothing again.

use crate::event_processor::follows::utils::find_follow_relationship;
use crate::event_processor::tags::utils::find_post_tag;
use crate::event_processor::utils::watcher::{
    retrieve_and_handle_event_line, HomeserverHashIdPath, WatcherTest,
};
use anyhow::Result;
use chrono::Utc;
use nexus_common::models::notification::Notification;
use nexus_common::types::Pagination;
use pubky::{Keypair, ResourcePath};
use pubky_social_specs::legacy_v0::{
    post_uri_builder, user_uri_builder, PubkyAppPost, PubkyAppPostKind, PubkyAppTag, PubkyAppUser,
};
use serde_json::{json, Value};

fn profile(name: &str) -> PubkyAppUser {
    PubkyAppUser {
        bio: None,
        image: None,
        links: None,
        name: format!("Watcher:HistoryReadAgain:{name}"),
        status: None,
    }
}

fn tag(uri: String) -> PubkyAppTag {
    PubkyAppTag {
        uri,
        label: "again".to_string(),
        created_at: Utc::now().timestamp_millis(),
    }
}

/// What `user_id` was told, with the time of each notification: one written again takes a
/// newer time.
async fn told(user_id: &str) -> Result<Value> {
    let notifications = Notification::get_by_id(user_id, Pagination::default()).await?;
    Ok(json!(notifications))
}

/// Hands the watcher the DEL of `owner_id`'s `path` and the PUT after it, as a history read
/// again does. The homeserver holds the object the PUT wrote.
async fn read_del_and_put_again(
    test: &WatcherTest,
    owner_id: &str,
    path: &ResourcePath,
) -> Result<()> {
    for kind in ["DEL", "PUT"] {
        let line = format!("{kind} pubky://{owner_id}{path}");
        let handler = test.event_processor_runner.event_handler.clone();
        retrieve_and_handle_event_line(&line, &test.homeserver_id, handler).await?;
    }
    Ok(())
}

/// Friends. The follower unfollows and follows again: the followee is told of a friend lost
/// and of a new one. Read again, the two events tell the followee nothing.
#[tokio_shared_rt::test(shared)]
async fn test_an_unfollow_and_follow_read_again_tell_the_followee_nothing() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let (follower_kp, followee_kp) = (Keypair::random(), Keypair::random());
    let follower_id = test.create_user(&follower_kp, &profile("Follower")).await?;
    let followee_id = test.create_user(&followee_kp, &profile("Followee")).await?;
    let follow_path = test.create_follow(&follower_kp, &followee_id).await?;
    let follow_back_path = test.create_follow(&followee_kp, &follower_id).await?;
    test.del(&follower_kp, &follow_path).await?;
    test.create_follow(&follower_kp, &followee_id).await?;
    let told_before = told(&followee_id).await?;
    assert_eq!(
        told_before.as_array().map(Vec::len),
        Some(3),
        "a follow, a friend lost and a new friend: {told_before}"
    );

    read_del_and_put_again(&test, &follower_id, &follow_path).await?;

    assert!(find_follow_relationship(&follower_id, &followee_id).await?);
    assert_eq!(told(&followee_id).await?, told_before);

    test.del(&follower_kp, &follow_path).await?;
    test.del(&followee_kp, &follow_back_path).await?;
    test.cleanup_user(&follower_kp).await?;
    test.cleanup_user(&followee_kp).await?;
    Ok(())
}

/// The tagger tags a post, removes the tag and puts it back: the author is told of the tag
/// and of its removal. Read again, the two events tell the author nothing.
#[tokio_shared_rt::test(shared)]
async fn test_an_untag_and_tag_of_a_post_read_again_tell_the_author_nothing() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let (author_kp, tagger_kp) = (Keypair::random(), Keypair::random());
    let author_id = test.create_user(&author_kp, &profile("Author")).await?;
    let tagger_id = test.create_user(&tagger_kp, &profile("PostTagger")).await?;
    let post = PubkyAppPost {
        content: "Watcher:HistoryReadAgain:Tagged".to_string(),
        kind: PubkyAppPostKind::Short,
        parent: None,
        embed: None,
        attachments: None,
        lock: None,
    };
    let (post_id, post_path) = test.create_post(&author_kp, &post).await?;
    let tag = tag(post_uri_builder(author_id.clone(), post_id.clone()));
    let tag_path = tag.hs_path();
    test.put(&tagger_kp, &tag_path, tag.clone()).await?;
    test.del(&tagger_kp, &tag_path).await?;
    test.put(&tagger_kp, &tag_path, tag).await?;
    let told_before = told(&author_id).await?;
    assert_eq!(
        told_before.as_array().map(Vec::len),
        Some(2),
        "a tag and its removal: {told_before}"
    );
    assert_eq!(
        told_before[0]["body"]["type"], "untag_post",
        "the tag put back is told once and keeps its first time: {told_before}"
    );

    read_del_and_put_again(&test, &tagger_id, &tag_path).await?;

    let taggers = find_post_tag(&author_id, &post_id, "again")
        .await?
        .map(|tag| tag.taggers);
    assert_eq!(taggers, Some(vec![tagger_id]));
    assert_eq!(told(&author_id).await?, told_before);

    test.del(&tagger_kp, &tag_path).await?;
    test.cleanup_post(&author_kp, &post_path).await?;
    test.cleanup_user(&author_kp).await?;
    test.cleanup_user(&tagger_kp).await?;
    Ok(())
}

/// The tagger tags a user, removes the tag and puts it back: the tagged user is told of the
/// tag and of its removal. Read again, the two events tell them nothing.
#[tokio_shared_rt::test(shared)]
async fn test_an_untag_and_tag_of_a_user_read_again_tell_the_tagged_user_nothing() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let (tagged_kp, tagger_kp) = (Keypair::random(), Keypair::random());
    let tagged_id = test.create_user(&tagged_kp, &profile("Tagged")).await?;
    let tagger_id = test.create_user(&tagger_kp, &profile("UserTagger")).await?;
    let tag = tag(user_uri_builder(tagged_id.clone()));
    let tag_path = tag.hs_path();
    test.put(&tagger_kp, &tag_path, tag.clone()).await?;
    test.del(&tagger_kp, &tag_path).await?;
    test.put(&tagger_kp, &tag_path, tag).await?;
    let told_before = told(&tagged_id).await?;
    assert_eq!(
        told_before.as_array().map(Vec::len),
        Some(2),
        "a tag and its removal: {told_before}"
    );
    assert_eq!(
        told_before[0]["body"]["type"], "untag_profile",
        "the tag put back is told once and keeps its first time: {told_before}"
    );

    read_del_and_put_again(&test, &tagger_id, &tag_path).await?;

    assert_eq!(told(&tagged_id).await?, told_before);

    test.del(&tagger_kp, &tag_path).await?;
    test.cleanup_user(&tagged_kp).await?;
    test.cleanup_user(&tagger_kp).await?;
    Ok(())
}
