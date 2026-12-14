use jazz_example_permissioned_resources_benchmark::{SeededCoreFiles, SelectedAllocator};
#[global_allocator]
static ALLOCATOR: SelectedAllocator = SelectedAllocator;
fn main() {
    divan::main();
}

/// An empty client's first sync of the Member's permissioned view, straight
/// from Core.
///
/// Sampling (the same for both first-sync benchmarks): Core is seeded and
/// checked once, then closed. Each sample copies Core's files and opens a
/// Core of its own on the copy as an untimed input, then times one first
/// sync against it (`sample_size = 1`), so no sample follows another on the
/// same Core. Seeding takes several seconds, too long to repeat for every
/// sample. One sync varies from run to run, so it takes 20 samples for the
/// result to hold still.
#[divan::bench(sample_count = 20, sample_size = 1)]
fn first_sync_direct_27518_file(bencher: divan::Bencher) {
    let core = SeededCoreFiles::new(1.0);
    bencher
        .with_inputs(|| core.open_copy())
        .bench_local_refs(|fixture| fixture.first_sync());
}

/// The same first sync through a fresh device-local native relay. Sampled
/// as `first_sync_direct_27518_file`: 20 syncs, each against its own copy
/// of one seeded Core.
#[divan::bench(sample_count = 20, sample_size = 1)]
fn first_sync_local_relay_27518_file(bencher: divan::Bencher) {
    let core = SeededCoreFiles::new(1.0);
    bencher
        .with_inputs(|| core.open_copy())
        .bench_local_refs(|fixture| fixture.first_sync_via_relay());
}
