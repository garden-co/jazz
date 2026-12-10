//! Wall-clock receipts for what a PosterShop editor notices. Names are
//! app-prefixed because the examples page matches CodSpeed results by exact
//! name; `metadata.ts` documents each timed iteration.

use jazz_example_poster_shop_benchmark::Fixture;

#[global_allocator]
static ALLOCATOR: jazz_benchmark_guard::Allocator = jazz_benchmark_guard::Allocator;

fn main() {
    jazz_benchmark_guard::refuse_contaminated_measurement();
    divan::main();
}

/// Opening a poster: subscribe to all five canvas surfaces and receive their
/// first results.
#[divan::bench(args = [4096], sample_count = 20)]
fn poster_shop_open_canvas(bencher: divan::Bencher<'_, '_>, shapes: usize) {
    let fixture = Fixture::new(shapes);
    bencher.bench_local(|| divan::black_box(fixture.open_canvas()));
}

/// Shapes drawn, untimed, on each sample's canvas before the timed one: the
/// first few draws on a freshly opened canvas still grow its live result and
/// warm its write path, and are slower than a draw on a canvas in use.
const ADD_SHAPE_WARM_DRAWS: usize = 10;

/// Drawing a shape: one local insert until the live ordered canvas shows it.
///
/// Each sample gets its own freshly seeded canvas with the live
/// subscriptions open and `ADD_SHAPE_WARM_DRAWS` shapes already drawn, and
/// times the next shape. With one canvas shared by every sample, each run
/// measured a single instance of the 4,096-row state, and the whole
/// distribution moved with it from run to run.
#[divan::bench(args = [4096], sample_count = 50, sample_size = 1)]
fn poster_shop_add_shape(bencher: divan::Bencher<'_, '_>, shapes: usize) {
    bencher
        .with_inputs(|| {
            let fixture = Fixture::new(shapes);
            let mut live = fixture.live_canvas();
            for _ in 0..ADD_SHAPE_WARM_DRAWS {
                assert_eq!(fixture.add_shape(&mut live), 1);
            }
            (fixture, live)
        })
        .bench_local_refs(|(fixture, live)| divan::black_box(fixture.add_shape(live)));
}

/// A collaborator's cursor moving while the 4,096-shape canvas stays live.
#[divan::bench(args = [4096], sample_count = 50)]
fn poster_shop_move_cursor(bencher: divan::Bencher<'_, '_>, shapes: usize) {
    let fixture = Fixture::new(shapes);
    let mut live = fixture.live_canvas();
    bencher.bench_local(|| divan::black_box(fixture.move_cursor(&mut live)));
}
