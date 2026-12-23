use crate::{run_setup, streams_benches::LIMIT_20};
use criterion::Criterion;
use nexus_common::db::kv::SortOrder;
use nexus_common::models::post::{PostStreamInput, PostStreamStore, StreamSource};
use nexus_common::types::StreamSorting;
use tokio::runtime::Runtime;

/// SORTING RELATED POST STREAMS BENCHMARKS
pub fn bench_stream_all_timeline(c: &mut Criterion) {
    println!("******************************************************************************");
    println!("Benchmarking the post streams with reach 'All' sorting 'Timeline'.");
    println!("******************************************************************************");

    run_setup();

    let rt = Runtime::new().unwrap();

    let post_stream_store = PostStreamStore::process_wide().unwrap();
    c.bench_function("stream_posts_all_timeline", |b| {
        b.to_async(&rt).iter(|| async {
            // Define all the arguments of the post stream
            let source = StreamSource::All;

            // Run the benchmark
            let post_stream = post_stream_store
                .stream(PostStreamInput {
                    source,
                    pagination: LIMIT_20,
                    order: SortOrder::Descending,
                    sorting: StreamSorting::Timeline,
                    ..Default::default()
                })
                .await
                .unwrap();
            std::hint::black_box(post_stream);
        });
    });
}

pub fn bench_stream_all_total_engagement(c: &mut Criterion) {
    println!("******************************************************************************");
    println!("Benchmarking the post streams with reach 'All' sorting 'TotalEngagement'.");
    println!("******************************************************************************");

    run_setup();

    let rt = Runtime::new().unwrap();

    let post_stream_store = PostStreamStore::process_wide().unwrap();
    c.bench_function("stream_posts_all_total_engagement", |b| {
        b.to_async(&rt).iter(|| async {
            // Define all the arguments of the post stream
            let source = StreamSource::All;

            // Run the benchmark
            let post_stream = post_stream_store
                .stream(PostStreamInput {
                    source,
                    pagination: LIMIT_20,
                    order: SortOrder::Descending,
                    sorting: StreamSorting::TotalEngagement,
                    ..Default::default()
                })
                .await
                .unwrap();
            std::hint::black_box(post_stream);
        });
    });
}
