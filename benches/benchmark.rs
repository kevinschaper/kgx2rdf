use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};

fn benchmark_curie_expansion(c: &mut Criterion) {
    use kgx2rdf::curie::CurieExpander;

    let expander = CurieExpander::new([
        ("MONDO".into(), "http://purl.obolibrary.org/obo/MONDO_".into()),
        ("HGNC".into(), "https://identifiers.org/hgnc:".into()),
        ("HP".into(), "http://purl.obolibrary.org/obo/HP_".into()),
        ("GO".into(), "http://purl.obolibrary.org/obo/GO_".into()),
        ("biolink".into(), "https://w3id.org/biolink/vocab/".into()),
    ]);

    let curies = vec![
        "MONDO:0000001",
        "HGNC:1234",
        "HP:0000001",
        "GO:0008150",
        "biolink:Gene",
    ];

    let mut group = c.benchmark_group("curie_expansion");
    group.throughput(Throughput::Elements(curies.len() as u64));

    group.bench_function("expand_batch", |b| {
        b.iter(|| {
            for curie in &curies {
                black_box(expander.expand(curie));
            }
        })
    });

    group.bench_function("expand_or_passthrough_batch", |b| {
        b.iter(|| {
            for curie in &curies {
                black_box(expander.expand_or_passthrough(curie));
            }
        })
    });

    group.finish();
}

fn benchmark_is_curie(c: &mut Criterion) {
    use kgx2rdf::curie::CurieExpander;

    let test_cases = vec![
        "MONDO:0000001",
        "http://example.org/foo",
        "https://example.org/bar",
        "no_colon_here",
        "biolink:Gene",
        ":invalid",
        "also_invalid:",
    ];

    let mut group = c.benchmark_group("is_curie");
    group.throughput(Throughput::Elements(test_cases.len() as u64));

    group.bench_function("check_batch", |b| {
        b.iter(|| {
            for case in &test_cases {
                black_box(CurieExpander::is_curie(case));
            }
        })
    });

    group.finish();
}

criterion_group!(benches, benchmark_curie_expansion, benchmark_is_curie);
criterion_main!(benches);
