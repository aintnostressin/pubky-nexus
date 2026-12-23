use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use nexus_common::models::post::PostStreamStore;
use nexus_common::{
    models::{
        tag::{search::PrefixFold, TagStore},
        user::UserStore,
    },
    types::Pagination,
};
use setup::run_setup;
use std::time::Duration;
use tokio::runtime::Runtime;

mod setup;

fn bench_user_search(c: &mut Criterion) {
    println!("******************************************************************************");
    println!("Benchmarking the user search.");
    println!("******************************************************************************");

    run_setup();
    let users = UserStore::process_wide().unwrap();

    let username = "a"; // Will match the anonymous users
    let rt = Runtime::new().unwrap();

    c.bench_with_input(
        BenchmarkId::new("user_search", username),
        &username,
        |b, &username| {
            b.to_async(&rt).iter(|| async {
                let result = users
                    .search_by_name(username, None, Some(40))
                    .await
                    .unwrap();
                std::hint::black_box(result);
            });
        },
    );
}

fn bench_tag_search(c: &mut Criterion) {
    println!("******************************************************************************");
    println!("Benchmarking the tag search.");
    println!("******************************************************************************");

    run_setup();

    let tag_prefix = "he"; // Matches 3 tags
    let rt = Runtime::new().unwrap();
    let tags = TagStore::process_wide().unwrap();

    let pagination = Pagination::default();
    c.bench_with_input(
        BenchmarkId::new("tag_search", tag_prefix),
        &tag_prefix,
        |b, &prefix| {
            b.to_async(&rt).iter(|| async {
                let result = tags
                    .search_labels(prefix, PrefixFold::Lowercase, &pagination)
                    .await
                    .unwrap();
                std::hint::black_box(result);
            });
        },
    );
}

fn bench_post_tag_search_by_timeline(c: &mut Criterion) {
    println!("******************************************************************************");
    println!("Benchmarking post tag search by timeline");
    println!("******************************************************************************");

    run_setup();

    let label = "free";
    let rt = Runtime::new().unwrap();

    let post_stream_store = PostStreamStore::process_wide().unwrap();
    c.bench_with_input(
        BenchmarkId::new("post_tag_search_by_timeline", label),
        &label,
        |b, &label| {
            b.to_async(&rt).iter(|| async {
                let pagination = Pagination {
                    skip: Some(0),
                    limit: Some(20),
                    start: None,
                    end: None,
                };
                let result = post_stream_store
                    .search_by_label(label, None, pagination)
                    .await
                    .unwrap();
                std::hint::black_box(result);
            });
        },
    );
}

fn bench_post_content_search(c: &mut Criterion) {
    println!("******************************************************************************");
    println!("Benchmarking post content search");
    println!("******************************************************************************");

    run_setup();

    let rt = Runtime::new().unwrap();

    // Each covers a different fuzzy-distance tier in fuzzy_token()
    let queries = &[
        ("api", "api"),                   // <=3 chars: exact match, 1 hit
        ("privacy", "privacy"),           // <=8 chars: 1-fuzzy, 4 hits
        ("transparency", "transparency"), // >8 chars: 2-fuzzy, 2 hits
        ("open_source", "open source"),   // multi-token AND, 6 hits
        ("free", "free"),                 // no match, empty-result path
    ];

    let post_stream_store = PostStreamStore::process_wide().unwrap();
    for (id, query) in queries {
        c.bench_with_input(
            BenchmarkId::new("post_content_search", id),
            query,
            |b, &query| {
                b.to_async(&rt).iter(|| async {
                    let result = post_stream_store
                        .search_by_content(query, None, None, 0, 20)
                        .await
                        .unwrap();
                    std::hint::black_box(result);
                });
            },
        );
    }
}

fn configure_criterion() -> Criterion {
    Criterion::default()
        .measurement_time(Duration::new(5, 0))
        .sample_size(100)
        .warm_up_time(Duration::new(1, 0))
}

criterion_group! {
    name = benches;
    config = configure_criterion();
    targets =   bench_user_search,
                bench_tag_search,
                bench_post_tag_search_by_timeline,
                bench_post_content_search
}

criterion_main!(benches);
