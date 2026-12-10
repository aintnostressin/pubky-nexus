use super::resource_utils::{
    compute_resource_id, count_resource_tags, delete_resources, find_resource_details,
    find_resource_tag, forget_takedown, resource_exists_in_graph, resource_is_tombstone,
    resource_stream_ids,
};
use super::utils::find_post_tag;
use crate::event_processor::posts::utils::find_post_details;
use crate::event_processor::users::utils::{find_user_counts, set_user_epoch};
use crate::event_processor::utils::watcher::{
    retrieve_and_handle_event_line, HomeserverHashIdPath, WatcherTest,
};
use anyhow::Result;
use chrono::Utc;
use nexus_common::models::resource::tag::TagResource;
use nexus_common::models::tag::search::TagSearch;
use nexus_common::models::tag::view::TagView;
use nexus_common::models::takedown::{is_taken_down, record_takedown};
use nexus_common::utils::test_utils::default_ingestor_tests;
use nexus_watcher::events::handlers::tag::tombstone_resource_if_taken_down;
use nexus_watcher::events::inputs::{Reference, ReferenceTarget};
use nexus_watcher::events::retry::RedisRetryStore;
use nexus_watcher::events::{DefaultEventHandler, Moderation};
use pubky::{recovery_file, Keypair, ResourcePath};
use pubky_social_specs::legacy_v0::traits::{HasIdPath, HashId};
use pubky_social_specs::legacy_v0::{
    post_uri_builder, tag_uri_builder, PubkyAppPost, PubkyAppTag, PubkyAppUser,
};
use pubky_social_specs::{PubkyId, PubkySocialTag};
use std::sync::Arc;
use tokio::fs;

const MODERATION_LABEL: &str = "label_to_moderate";

#[tokio_shared_rt::test(shared)]
async fn test_moderation_deletes_pubky_app_tag() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;
    let (_author_kp, author_id, post_id) = create_author_and_post(&mut test).await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "pubky-app").await?;

    let label = "mod_pubky_app";
    let tag_uri = put_pubky_app_post_tag(
        &mut test, &tagger_kp, &tagger_id, &author_id, &post_id, label,
    )
    .await?;

    let post_tag = find_post_tag(&author_id, &post_id, label)
        .await?
        .expect("post tag should exist before moderation");
    assert_eq!(post_tag.taggers_count, 1);

    moderate_tag(&mut test, &moderator_kp, &tag_uri).await?;

    let post_tag = find_post_tag(&author_id, &post_id, label).await?;
    assert!(post_tag.is_none(), "pubky.app tag should be moderated");

    Ok(())
}

/// Nexus no longer indexes another app's tag folder, but the tags indexed from one before stay,
/// keyed by tagger and tag id like their `pubky.app` copy. A moderator tag naming such a tag's
/// app-folder address still takes it down, a resource tag and a post tag alike.
#[tokio_shared_rt::test(shared)]
async fn test_moderation_through_an_app_folder_address_deletes_the_tag() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;
    let (_author_kp, author_id, post_id) = create_author_and_post(&mut test).await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "app-folder").await?;

    let target_uri = format!("https://example.com/moderate-app-folder/{tagger_id}");
    let resource_label = "mod_app_folder_res";
    let (resource_tag_uri, resource_id) = put_pubky_app_resource_tag(
        &mut test,
        &tagger_kp,
        &tagger_id,
        &target_uri,
        resource_label,
    )
    .await?;
    let post_label = "mod_app_folder_post";
    let post_tag_uri = put_pubky_app_post_tag(
        &mut test, &tagger_kp, &tagger_id, &author_id, &post_id, post_label,
    )
    .await?;
    assert!(
        find_resource_tag(&resource_id, resource_label)
            .await?
            .is_some(),
        "resource tag should exist before moderation"
    );
    assert!(
        find_post_tag(&author_id, &post_id, post_label)
            .await?
            .is_some(),
        "post tag should exist before moderation"
    );

    moderate_tag(
        &mut test,
        &moderator_kp,
        &app_folder_address(&resource_tag_uri),
    )
    .await?;
    moderate_tag(&mut test, &moderator_kp, &app_folder_address(&post_tag_uri)).await?;

    assert!(
        find_resource_tag(&resource_id, resource_label)
            .await?
            .is_none(),
        "resource tag should be moderated through its app-folder address"
    );
    assert!(
        find_post_tag(&author_id, &post_id, post_label)
            .await?
            .is_none(),
        "post tag should be moderated through its app-folder address"
    );

    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn test_moderation_keeps_same_label_resource_tag_from_same_user() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;
    let (_author_kp, author_id, post_id) = create_author_and_post(&mut test).await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "same-user").await?;

    let label = "mod_same_user";
    let pubky_app_tag_uri = put_pubky_app_post_tag(
        &mut test, &tagger_kp, &tagger_id, &author_id, &post_id, label,
    )
    .await?;
    let target_uri = format!("https://example.com/same-user/{tagger_id}");
    let (_resource_tag_uri, resource_id) =
        put_pubky_app_resource_tag(&mut test, &tagger_kp, &tagger_id, &target_uri, label).await?;

    moderate_tag(&mut test, &moderator_kp, &pubky_app_tag_uri).await?;

    assert!(
        find_post_tag(&author_id, &post_id, label).await?.is_none(),
        "targeted pubky.app tag should be moderated"
    );
    assert!(
        find_resource_tag(&resource_id, label).await?.is_some(),
        "same-label resource tag from same user should remain"
    );

    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn test_moderation_keeps_same_label_pubky_app_tag_from_different_user() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;
    let (_author_kp, author_id, post_id) = create_author_and_post(&mut test).await?;
    let (pubky_tagger_kp, pubky_tagger_id) =
        create_tagger(&mut test, "different-user-pubky").await?;
    let (resource_tagger_kp, resource_tagger_id) =
        create_tagger(&mut test, "different-user-resource").await?;

    let label = "mod_diff_user";
    put_pubky_app_post_tag(
        &mut test,
        &pubky_tagger_kp,
        &pubky_tagger_id,
        &author_id,
        &post_id,
        label,
    )
    .await?;
    let target_uri = format!("https://example.com/different-user/{resource_tagger_id}");
    let (resource_tag_uri, resource_id) = put_pubky_app_resource_tag(
        &mut test,
        &resource_tagger_kp,
        &resource_tagger_id,
        &target_uri,
        label,
    )
    .await?;

    moderate_tag(&mut test, &moderator_kp, &resource_tag_uri).await?;

    assert!(
        find_resource_tag(&resource_id, label).await?.is_none(),
        "targeted resource tag should be moderated"
    );
    let post_tag = find_post_tag(&author_id, &post_id, label)
        .await?
        .expect("same-label pubky.app tag from another user should remain");
    assert_eq!(post_tag.taggers_count, 1);
    assert!(post_tag.taggers.contains(&pubky_tagger_id));

    Ok(())
}

/// A moderator tag whose target names nothing Nexus deletes (a follow) is a no-op that
/// succeeds: nothing is deleted or indexed.
#[tokio_shared_rt::test(shared)]
async fn test_moderation_of_an_unresolved_target_is_a_no_op() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;
    let moderator_id = moderator_kp.public_key().to_z32();
    let (_author_kp, author_id, post_id) = create_author_and_post(&mut test).await?;
    let tagged_before = find_user_counts(&moderator_id).await.tagged;

    // Switch OFF event processing so the tag is handled only by the call below
    test = test.remove_event_processing().await;

    let follow = format!("pubky://{author_id}/pub/pubky.app/follows/{moderator_id}");
    let tag = PubkyAppTag {
        uri: follow.clone(),
        label: MODERATION_LABEL.to_string(),
        created_at: Utc::now().timestamp_millis(),
    };
    let tag_id = tag.create_id();
    test.put(&moderator_kp, &tag.hs_path(), &tag).await?;

    let tag_event = format!("PUT pubky://{moderator_id}/pub/pubky.app/tags/{tag_id}");
    let event_handler = test.event_processor_runner.event_handler.clone();
    retrieve_and_handle_event_line(&tag_event, &test.homeserver_id, event_handler)
        .await
        .unwrap_or_else(|err| panic!("moderating {follow} should succeed: {err:?}"));

    let post = find_post_details(&author_id, &post_id).await?;
    assert!(!post.deleted, "the v0 post must not be moderated");
    assert!(
        !is_taken_down(&follow).await?,
        "nothing is recorded for a target Nexus never deletes"
    );
    assert_eq!(
        find_user_counts(&moderator_id).await.tagged,
        tagged_before,
        "the moderator tag must not be indexed"
    );

    Ok(())
}

/// A moderator tag on a foreign URI, written with a fragment that normalizes away, makes its
/// `Resource` a tombstone: its address is cleared and it is flagged `deleted`, and every tag on
/// it stays, whoever wrote it, as on a deleted post. The resource stream leaves it out, and a
/// tag's own view shows no address. Another URI's `Resource` is left alone. A later tag on the
/// URI lands on the tombstone and doesn't bring the address back.
#[tokio_shared_rt::test(shared)]
async fn test_moderation_makes_a_foreign_resource_a_tombstone_and_keeps_its_tags() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "resource-takedown").await?;
    let (other_kp, other_id) = create_tagger(&mut test, "resource-takedown-other").await?;

    let url = format!("https://example.com/takedown/{tagger_id}");
    let kept_url = format!("{url}/kept");
    let run = Utc::now().timestamp_millis() % 100_000_000;
    let (label, other_label, later_label) = (
        format!("restd{run}a"),
        format!("restd{run}b"),
        format!("restd{run}c"),
    );
    let (tag_uri, resource_id) =
        put_pubky_app_resource_tag(&mut test, &tagger_kp, &tagger_id, &url, &label).await?;
    let (other_tag_uri, _) =
        put_pubky_app_resource_tag(&mut test, &other_kp, &other_id, &url, &other_label).await?;
    let (kept_tag_uri, kept_id) =
        put_pubky_app_resource_tag(&mut test, &tagger_kp, &tagger_id, &kept_url, &label).await?;
    let before = find_resource_details(&resource_id)
        .await?
        .expect("the tags create the Resource");
    assert_eq!((before.uri.as_str(), before.deleted), (url.as_str(), false));
    assert!(resource_stream_ids(&label).await?.contains(&resource_id));

    moderate_tag(&mut test, &moderator_kp, &format!("{url}#comments")).await?;

    assert!(
        resource_is_tombstone(&resource_id).await?,
        "the Resource is flagged deleted and its address is cleared"
    );
    assert_eq!(
        count_resource_tags(&resource_id).await?,
        2,
        "every tag on it stays"
    );
    assert!(
        is_taken_down(&resource_id).await?,
        "recorded under the Resource's id"
    );
    let kept = find_resource_details(&kept_id)
        .await?
        .expect("another URI's Resource stays");
    assert_eq!(
        (kept.uri.as_str(), kept.deleted),
        (kept_url.as_str(), false),
        "another URI's Resource is left alone"
    );
    let listed = resource_stream_ids(&label).await?;
    assert!(
        listed.contains(&kept_id) && !listed.contains(&resource_id),
        "the stream lists the kept Resource and leaves the tombstone out: {listed:?}"
    );
    let (_, tag_id) = tag_uri
        .rsplit_once('/')
        .expect("a tag address ends in its id");
    let tag_view = TagView::get_by_tagger_and_id(&tagger_id, tag_id)
        .await?
        .expect("the tag stays");
    assert_eq!(tag_view.uri, "", "the tag's view shows no address");

    let (later_tag_uri, _) =
        put_pubky_app_resource_tag(&mut test, &tagger_kp, &tagger_id, &url, &later_label).await?;
    assert!(
        find_resource_tag(&resource_id, &later_label)
            .await?
            .is_some(),
        "a later tag lands on the tombstone"
    );
    assert!(
        resource_is_tombstone(&resource_id).await?,
        "a later tag doesn't bring the address back"
    );

    del_tag(&mut test, &other_kp, &other_tag_uri).await?;
    for tag_uri in [&tag_uri, &kept_tag_uri, &later_tag_uri] {
        del_tag(&mut test, &tagger_kp, tag_uri).await?;
    }
    forget_takedown(&resource_id).await?;
    for label in [label, other_label, later_label] {
        TagSearch::del_from_index(&label).await?;
    }
    test.cleanup_user(&tagger_kp).await?;
    test.cleanup_user(&other_kp).await?;
    Ok(())
}

/// A moderator tag on a URL longer than a `social/v1` tag's target may be is refused like any
/// such tag, so no takedown is recorded, and the moderator's next tag still applies.
#[tokio_shared_rt::test(shared)]
async fn test_moderation_of_a_url_over_the_cap_is_refused() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;

    let run = Utc::now().timestamp_millis();
    let long_url = format!(
        "https://example.com/takedown-long/{run}?q={}",
        "a".repeat(9_000)
    );
    let short_url = format!("https://example.com/takedown-long/{run}");
    moderate_tag(&mut test, &moderator_kp, &long_url).await?;
    moderate_tag(&mut test, &moderator_kp, &short_url).await?;

    assert!(
        !is_taken_down(&compute_resource_id(&long_url)).await?,
        "no takedown is recorded"
    );
    assert!(
        is_taken_down(&compute_resource_id(&short_url)).await?,
        "the moderator's next tag applies"
    );
    forget_takedown(&compute_resource_id(&short_url)).await?;

    Ok(())
}

/// A `social/v1` moderator tag on a URL of 1,000 CJK characters, which `social/v1` accepts and
/// which normalizes to over 8 kB, takes down the `Resource` a `social/v1` tag created on it, and
/// its event processes: the takedown is keyed by the `Resource`'s id, which Neo4j's index on
/// `Takedown(uri)` holds whatever the URL's length. Read again by a Nexus whose moderator it
/// isn't, the same tag lands on the tombstone like any other.
#[tokio_shared_rt::test(shared)]
async fn test_social_v1_moderation_of_a_long_cjk_url_takes_its_resource_down() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    // A moderator of its own, at `v1` so its `social/v1` tag is read: the shared moderator
    // never flips.
    let (moderator_kp, moderator_id) = create_tagger(&mut test, "cjk-takedown-moderator").await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "cjk-takedown").await?;
    for user_id in [&moderator_id, &tagger_id] {
        set_user_epoch(user_id, "v1").await?;
    }

    // Unique per run, in the characters themselves: a prefix would take the URL over the cap.
    let run = Utc::now().timestamp_millis().to_string();
    let cjk: String = run
        .bytes()
        .map(|digit| char::from_u32(0x4E00 + u32::from(digit - b'0')).expect("a CJK character"))
        .chain(std::iter::repeat('中'))
        .take(1_000)
        .collect();
    let url = format!("https://example.com/{cjk}");
    assert!(url.chars().count() <= 1_024, "social/v1 accepts the URL");
    let resource_id = compute_resource_id(&url);

    let label = format!("cjktd{}", &run[run.len() - 8..]);
    let tagger_tag_path = test
        .put_v1_tag(&tagger_kp, &PubkySocialTag::new(url.clone(), label.clone()))
        .await?;
    assert!(
        find_resource_tag(&resource_id, &label).await?.is_some(),
        "the social/v1 tag creates the Resource"
    );

    // Read only by the handler below, whose moderator is the one above.
    test.ensure_event_processing = false;
    let moderator_tag = PubkySocialTag::new(url.clone(), MODERATION_LABEL.to_string());
    let tag_path = test.put_v1_tag(&moderator_kp, &moderator_tag).await?;
    let moderation = Arc::new(Moderation {
        id: PubkyId::try_from(moderator_id.as_str()).expect("a valid user id"),
        tags: vec![MODERATION_LABEL.to_string()],
    });
    let handler = Arc::new(DefaultEventHandler::new(
        moderation,
        default_ingestor_tests(),
        test.event_processor_runner.client.clone(),
        test.temp_dir.path().to_path_buf(),
        Arc::new(RedisRetryStore::new()),
    ));
    let tag_event = format!("PUT pubky://{moderator_id}{tag_path}");
    retrieve_and_handle_event_line(&tag_event, &test.homeserver_id, handler)
        .await
        .unwrap_or_else(|err| panic!("the moderator's tag should process: {err:?}"));

    assert!(
        resource_is_tombstone(&resource_id).await?,
        "the Resource becomes a tombstone"
    );
    assert_eq!(
        count_resource_tags(&resource_id).await?,
        1,
        "the tagger's tag stays"
    );
    assert!(
        is_taken_down(&resource_id).await?,
        "recorded under the Resource's id"
    );

    // The watcher's own processor reads the same tag as an ordinary one: it lands on the
    // tombstone.
    test.ensure_event_processing = true;
    test.ensure_event_processing_complete().await?;
    assert!(
        resource_is_tombstone(&resource_id).await?,
        "the takedown holds against a tag on the URL"
    );
    assert_eq!(count_resource_tags(&resource_id).await?, 2);

    // While both are at `v1`, so the gate lets their `social/v1` deletes through.
    test.del(&moderator_kp, &tag_path).await?;
    test.del(&tagger_kp, &tagger_tag_path).await?;
    assert!(
        !resource_exists_in_graph(&resource_id).await?,
        "the Resource goes with its last tag"
    );
    forget_takedown(&resource_id).await?;
    for label in [label.as_str(), MODERATION_LABEL] {
        TagSearch::del_from_index(label).await?;
    }
    // Back to `v0`, so the gate lets the `pubky.app` cleanup through.
    for (user_kp, user_id) in [(&moderator_kp, &moderator_id), (&tagger_kp, &tagger_id)] {
        set_user_epoch(user_id, "v0").await?;
        test.cleanup_user(user_kp).await?;
    }
    Ok(())
}

/// A takedown of a foreign URI that nobody tagged yet is recorded, so the first tag read after
/// it creates the `Resource` as a tombstone. Once its last tag is deleted the `Resource` goes,
/// as any does, and the takedown stays, so the next tag creates a tombstone again.
#[tokio_shared_rt::test(shared)]
async fn test_takedown_of_a_foreign_resource_read_before_its_tags_holds() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "resource-takedown-first").await?;

    let url = format!("https://example.com/takedown-first/{tagger_id}");
    let resource_id = compute_resource_id(&url);
    moderate_tag(&mut test, &moderator_kp, &url).await?;
    assert!(
        !resource_exists_in_graph(&resource_id).await?,
        "a takedown alone creates no Resource"
    );

    let (tag_uri, _) =
        put_pubky_app_resource_tag(&mut test, &tagger_kp, &tagger_id, &url, "mod_first").await?;
    assert!(
        resource_is_tombstone(&resource_id).await?,
        "the tag read after the takedown creates a tombstone"
    );
    assert_eq!(
        count_resource_tags(&resource_id).await?,
        1,
        "the tag is kept"
    );

    del_tag(&mut test, &tagger_kp, &tag_uri).await?;
    assert!(
        !resource_exists_in_graph(&resource_id).await?,
        "a Resource left with no tag goes"
    );
    let (tag_uri, _) =
        put_pubky_app_resource_tag(&mut test, &tagger_kp, &tagger_id, &url, "mod_first").await?;
    assert!(
        resource_is_tombstone(&resource_id).await?,
        "the next tag creates a tombstone again"
    );

    del_tag(&mut test, &tagger_kp, &tag_uri).await?;
    forget_takedown(&resource_id).await?;
    test.cleanup_user(&tagger_kp).await?;
    Ok(())
}

/// The write of a `Resource` tag looks for the takedown itself: with one recorded under the key
/// it is given, a new `Resource` is created as a tombstone and its address is never stored; with
/// none, the `Resource` keeps its address.
#[tokio_shared_rt::test(shared)]
async fn test_a_resource_tag_write_creates_a_tombstone_under_a_recorded_takedown() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "resource-takedown-write").await?;

    let url = format!("https://example.com/takedown-write/{tagger_id}");
    let kept_url = format!("{url}/kept");
    let (resource_id, kept_id) = (compute_resource_id(&url), compute_resource_id(&kept_url));
    let moderator_tag = tag_uri_builder(tagger_id.clone(), "MODERATORTAG".to_string());
    record_takedown(&resource_id, &moderator_tag).await?;

    for (uri, id, tag_id) in [
        (&url, &resource_id, "TAGONE"),
        (&kept_url, &kept_id, "TAGTWO"),
    ] {
        TagResource::put_to_graph_resource(
            &tagger_id,
            id,
            uri,
            "https",
            id,
            tag_id,
            &tag_uri_builder(tagger_id.clone(), tag_id.to_string()),
            "mod_write",
            Utc::now().timestamp_millis(),
        )
        .await?;
    }

    assert!(
        resource_is_tombstone(&resource_id).await?,
        "created as a tombstone"
    );
    assert_eq!(count_resource_tags(&resource_id).await?, 1, "with its tag");
    let kept = find_resource_details(&kept_id)
        .await?
        .expect("the Resource with no takedown is created");
    assert_eq!(
        (kept.uri.as_str(), kept.deleted),
        (kept_url.as_str(), false)
    );

    delete_resources(&[&resource_id, &kept_id]).await?;
    forget_takedown(&resource_id).await?;
    test.cleanup_user(&tagger_kp).await?;
    Ok(())
}

/// A tag written while the moderator's tag was read elsewhere doesn't keep its `Resource` up:
/// once written, a recorded takedown makes the `Resource` a tombstone, with the tag on it. A
/// `Resource` not taken down is left alone.
#[tokio_shared_rt::test(shared)]
async fn test_resource_tagged_while_its_takedown_was_recorded_becomes_a_tombstone() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "resource-takedown-race").await?;

    let url = format!("https://example.com/takedown-race/{tagger_id}");
    let kept_url = format!("{url}/kept");
    let (resource_id, kept_id) = (compute_resource_id(&url), compute_resource_id(&kept_url));
    // The writes that looked for the takedown before it was recorded.
    let (tag_uri, _) =
        put_pubky_app_resource_tag(&mut test, &tagger_kp, &tagger_id, &url, "mod_race").await?;
    let (kept_tag_uri, _) =
        put_pubky_app_resource_tag(&mut test, &tagger_kp, &tagger_id, &kept_url, "mod_race")
            .await?;

    // The takedown, recorded by another loop that found no Resource yet.
    let moderator_tag = tag_uri_builder(tagger_id.clone(), "MODERATORTAG".to_string());
    record_takedown(&resource_id, &moderator_tag).await?;
    assert!(!resource_is_tombstone(&resource_id).await?);

    let foreign = |uri: &str| Reference {
        uri: uri.to_string(),
        target: ReferenceTarget::Foreign,
    };
    assert!(tombstone_resource_if_taken_down(&foreign(&url)).await?);
    assert!(!tombstone_resource_if_taken_down(&foreign(&kept_url)).await?);

    assert!(
        resource_is_tombstone(&resource_id).await?,
        "the Resource written before the takedown was recorded becomes a tombstone"
    );
    assert_eq!(count_resource_tags(&resource_id).await?, 1, "its tag stays");
    assert!(!resource_is_tombstone(&kept_id).await?);
    assert!(resource_exists_in_graph(&kept_id).await?);

    for tag_uri in [&tag_uri, &kept_tag_uri] {
        del_tag(&mut test, &tagger_kp, tag_uri).await?;
    }
    forget_takedown(&resource_id).await?;
    test.cleanup_user(&tagger_kp).await?;
    Ok(())
}

/// A takedown left unfinished (its write failed, or the watcher stopped before it) is finished
/// by the next tag on the URI: the `Resource` becomes a tombstone, with both tags on it.
#[tokio_shared_rt::test(shared)]
async fn test_a_later_tag_finishes_an_unfinished_resource_takedown() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "resource-takedown-finish").await?;

    let url = format!("https://example.com/takedown-finish/{tagger_id}");
    let resource_id = compute_resource_id(&url);
    let (tag_uri, _) =
        put_pubky_app_resource_tag(&mut test, &tagger_kp, &tagger_id, &url, "mod_finish").await?;
    // Recorded, but the `Resource` kept its address.
    let moderator_tag = tag_uri_builder(tagger_id.clone(), "MODERATORTAG".to_string());
    record_takedown(&resource_id, &moderator_tag).await?;
    assert!(!resource_is_tombstone(&resource_id).await?);

    let (later_tag_uri, _) =
        put_pubky_app_resource_tag(&mut test, &tagger_kp, &tagger_id, &url, "mod_finish_later")
            .await?;

    assert!(
        resource_is_tombstone(&resource_id).await?,
        "the next tag on the URI finishes the takedown"
    );
    assert_eq!(
        count_resource_tags(&resource_id).await?,
        2,
        "both tags stay"
    );

    for tag_uri in [&tag_uri, &later_tag_uri] {
        del_tag(&mut test, &tagger_kp, tag_uri).await?;
    }
    forget_takedown(&resource_id).await?;
    test.cleanup_user(&tagger_kp).await?;
    Ok(())
}

/// A post has one node whichever epoch's address names it: a moderator tag written as the
/// `social/v1` address of an indexed `pubky.app` post takes that post down.
#[tokio_shared_rt::test(shared)]
async fn test_moderation_through_the_social_v1_address_of_a_post_takes_it_down() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;
    let (_author_kp, author_id, post_id) = create_author_and_post(&mut test).await?;

    let social_v1_post = format!("pubky://{author_id}/pub/social/v1/posts/{post_id}");
    moderate_tag(&mut test, &moderator_kp, &social_v1_post).await?;

    // Edge-free, so hard-deleted rather than tombstoned.
    assert!(
        find_post_details(&author_id, &post_id).await.is_err(),
        "the post must be taken down through its v1 address"
    );

    Ok(())
}

/// A takedown of a tag is recorded under its address, so it holds when the same tag is replayed.
#[tokio_shared_rt::test(shared)]
async fn test_takedown_of_a_tag_holds_on_replay() -> Result<()> {
    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;
    let (_author_kp, author_id, post_id) = create_author_and_post(&mut test).await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "tag-replay").await?;

    let label = "mod_tag_replay";
    let tag_uri = put_pubky_app_post_tag(
        &mut test, &tagger_kp, &tagger_id, &author_id, &post_id, label,
    )
    .await?;
    assert!(
        find_post_tag(&author_id, &post_id, label).await?.is_some(),
        "the tag should exist before moderation"
    );

    moderate_tag(&mut test, &moderator_kp, &tag_uri).await?;
    assert!(
        find_post_tag(&author_id, &post_id, label).await?.is_none(),
        "the tag should be moderated"
    );

    let replayed_uri = put_pubky_app_post_tag(
        &mut test, &tagger_kp, &tagger_id, &author_id, &post_id, label,
    )
    .await?;
    assert_eq!(replayed_uri, tag_uri, "the same tag, replayed");
    assert!(
        find_post_tag(&author_id, &post_id, label).await?.is_none(),
        "the takedown holds when the tag is replayed"
    );

    Ok(())
}

/// A `social/v1` tag on a URL is published on the feed under its file's address. A takedown
/// retracts it under that same address, and the author's later delete of the file appends
/// nothing and leaves no put live.
#[tokio_shared_rt::test(shared)]
async fn test_moderation_of_a_social_v1_resource_tag_retracts_its_feed_line() -> Result<()> {
    use nexus_common::models::event::resource_changes::{ResourceChange, ResourceChangeOp};
    use pubky_social_specs::traits::{HasIdPath, HashId as _};
    use pubky_social_specs::PubkySocialTag;

    async fn authored_since(author: &str, mut cursor: u64) -> Result<Vec<ResourceChange>> {
        let mut lines = Vec::new();
        loop {
            let (page, _, _) = ResourceChange::get_from_index(cursor, 1000).await?;
            if page.lines.is_empty() {
                break;
            }
            cursor = page.next_cursor;
            lines.extend(page.lines.into_iter().filter(|line| line.author == author));
        }
        Ok(lines)
    }

    let mut test = WatcherTest::setup(None).await?;
    let moderator_kp = create_moderator(&mut test).await?;
    let (tagger_kp, tagger_id) = create_tagger(&mut test, "social-v1-feed").await?;
    let profile: ResourcePath = "/pub/social/v1/profile.json".parse()?;
    test.put(
        &tagger_kp,
        &profile,
        &serde_json::json!({"name":"V1 feed tagger"}),
    )
    .await?;
    let (_, _, start) = ResourceChange::get_from_index(0, 0).await?;

    let target_uri = format!("https://example.com/moderate-v1-feed/{tagger_id}");
    let label = "mod_v1_feed";
    let tag = PubkySocialTag::new(target_uri.clone(), label.into());
    let path = PubkySocialTag::create_path(&tag.create_id());
    let storage: ResourcePath = path.parse()?;
    let tag_uri = format!("pubky://{tagger_id}{path}");
    test.put(&tagger_kp, &storage, &tag).await?;
    let resource_id = compute_resource_id(&target_uri);
    assert!(find_resource_tag(&resource_id, label).await?.is_some());

    let lines = authored_since(&tagger_id, start).await?;
    let put = lines
        .iter()
        .find(|line| line.op == ResourceChangeOp::Put)
        .expect("the v1 tag is published on the feed")
        .clone();
    assert_eq!(put.object_path, path);

    moderate_tag(&mut test, &moderator_kp, &tag_uri).await?;
    assert!(
        find_resource_tag(&resource_id, label).await?.is_none(),
        "the v1 tag is taken down"
    );
    let lines = authored_since(&tagger_id, start).await?;
    let last = lines.last().expect("the takedown appends a del line");
    assert_eq!(
        last.op,
        ResourceChangeOp::Del,
        "the takedown retracts the put"
    );
    assert_eq!(last.object_path, put.object_path);
    assert_eq!(last.resource_id, put.resource_id);
    let after_takedown = lines.len();

    // The author's own delete finds nothing left to retract.
    test.del(&tagger_kp, &storage).await?;
    retrieve_and_handle_event_line(
        &format!("DEL {tag_uri}"),
        &test.homeserver_id,
        test.event_processor_runner.event_handler.clone(),
    )
    .await?;
    let lines = authored_since(&tagger_id, start).await?;
    assert_eq!(lines.len(), after_takedown, "a later DEL appends nothing");
    assert_eq!(lines.last().unwrap().op, ResourceChangeOp::Del);
    assert!(lines.iter().all(|line| line.object_path == put.object_path));

    test.del(&tagger_kp, &profile).await?;
    Ok(())
}

async fn create_moderator(test: &mut WatcherTest) -> Result<Keypair> {
    let moderator_recovery_file =
        fs::read("./tests/event_processor/utils/moderator_key.pkarr").await?;
    let moderator_kp = recovery_file::decrypt_recovery_file(&moderator_recovery_file, "password")?;
    let moderator = test_user("Mod:Moderator", "moderator");
    test.create_user(&moderator_kp, &moderator).await?;
    Ok(moderator_kp)
}

async fn create_author_and_post(test: &mut WatcherTest) -> Result<(Keypair, String, String)> {
    let author_kp = Keypair::random();
    let author = test_user("Mod:Author", "author");
    let author_id = test.create_user(&author_kp, &author).await?;
    let post = PubkyAppPost {
        content: format!("Watcher:TagModerate:Post:{author_id}"),
        ..Default::default()
    };
    let (post_id, _) = test.create_post(&author_kp, &post).await?;
    Ok((author_kp, author_id, post_id))
}

async fn create_tagger(test: &mut WatcherTest, suffix: &str) -> Result<(Keypair, String)> {
    let tagger_kp = Keypair::random();
    let tagger = test_user("Mod:Tagger", suffix);
    let tagger_id = test.create_user(&tagger_kp, &tagger).await?;
    Ok((tagger_kp, tagger_id))
}

async fn put_pubky_app_post_tag(
    test: &mut WatcherTest,
    tagger_kp: &Keypair,
    tagger_id: &str,
    author_id: &str,
    post_id: &str,
    label: &str,
) -> Result<String> {
    let tag = PubkyAppTag {
        uri: post_uri_builder(author_id.to_string(), post_id.to_string()),
        label: label.to_string(),
        created_at: Utc::now().timestamp_millis(),
    };
    let tag_id = tag.create_id();
    let tag_uri = tag_uri_builder(tagger_id.to_string(), tag_id);
    let tag_path = tag.hs_path();
    test.put(tagger_kp, &tag_path, tag).await?;
    Ok(tag_uri)
}

async fn put_pubky_app_resource_tag(
    test: &mut WatcherTest,
    tagger_kp: &Keypair,
    tagger_id: &str,
    target_uri: &str,
    label: &str,
) -> Result<(String, String)> {
    let tag = PubkyAppTag {
        uri: target_uri.to_string(),
        label: label.to_string(),
        created_at: Utc::now().timestamp_millis(),
    };
    let tag_id = tag.create_id();
    let resource_id = compute_resource_id(target_uri);
    let tag_uri = tag_uri_builder(tagger_id.to_string(), tag_id);
    let tag_path = tag.hs_path();
    test.put(tagger_kp, &tag_path, tag).await?;
    Ok((tag_uri, resource_id))
}

/// Deletes the `pubky.app` tag at `tag_uri` from its tagger's homeserver. A `Resource` left with
/// no tag goes with it.
async fn del_tag(test: &mut WatcherTest, tagger_kp: &Keypair, tag_uri: &str) -> Result<()> {
    let (_, tag_id) = tag_uri
        .rsplit_once('/')
        .expect("a tag address ends in its id");
    let tag_path: ResourcePath = PubkyAppTag::create_path(tag_id).parse()?;
    test.del(tagger_kp, &tag_path).await
}

/// The address the same tag file had in another app's folder (`mapky`).
fn app_folder_address(pubky_app_tag_uri: &str) -> String {
    pubky_app_tag_uri.replace("/pub/pubky.app/tags/", "/pub/mapky/tags/")
}

async fn moderate_tag(
    test: &mut WatcherTest,
    moderator_kp: &Keypair,
    target_tag_uri: &str,
) -> Result<()> {
    let tag = PubkyAppTag {
        uri: target_tag_uri.to_string(),
        label: MODERATION_LABEL.to_string(),
        created_at: Utc::now().timestamp_millis(),
    };
    let tag_path = tag.hs_path();
    test.put(moderator_kp, &tag_path, tag).await
}

fn test_user(name: &str, bio: &str) -> PubkyAppUser {
    PubkyAppUser {
        bio: Some(bio.to_string()),
        name: name.to_string(),
        ..Default::default()
    }
}
