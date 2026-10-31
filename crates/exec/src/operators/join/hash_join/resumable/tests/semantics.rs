use super::*;

fn oracle(kind: JoinKind, probe: &[Option<i64>], build: &[Option<i64>]) -> Vec<Vec<Option<i64>>> {
    let probe_ids = (0..probe.len()).map(|row| Some(100 + row as i64)).collect::<Vec<_>>();
    let build_ids = (0..build.len()).map(|row| Some(200 + row as i64)).collect::<Vec<_>>();
    let mut matched_build = vec![false; build.len()];
    let mut rows = Vec::new();

    for (probe_row, key) in probe.iter().enumerate() {
        let matches = build.iter().enumerate().filter_map(|(build_row, build_key)| {
            (kind == JoinKind::Cross || key.is_some() && key == build_key).then_some(build_row)
        }).collect::<Vec<_>>();
        let matched = !matches.is_empty();
        match kind {
            JoinKind::Semi if matched => rows.push(vec![probe_ids[probe_row]]),
            JoinKind::Anti if !matched => rows.push(vec![probe_ids[probe_row]]),
            JoinKind::NullAwareAnti if !matched
                && (build.is_empty() || key.is_some() && build.iter().all(Option::is_some)) =>
            {
                rows.push(vec![probe_ids[probe_row]]);
            }
            JoinKind::RightSemi | JoinKind::RightAnti => {
                for build_row in matches {
                    matched_build[build_row] = true;
                }
            }
            JoinKind::Inner | JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Cross => {
                for build_row in &matches {
                    rows.push(vec![probe_ids[probe_row], build_ids[*build_row]]);
                    matched_build[*build_row] = true;
                }
                if !matched && matches!(kind, JoinKind::Left | JoinKind::Full) {
                    rows.push(vec![probe_ids[probe_row], None]);
                }
            }
            JoinKind::Single => unreachable!("single cardinality is covered separately"),
            _ => {}
        }
    }

    match kind {
        JoinKind::Right | JoinKind::Full => {
            for (row, id) in build_ids.iter().enumerate() {
                if !matched_build[row] {
                    rows.push(vec![None, *id]);
                }
            }
        }
        JoinKind::RightSemi => {
            for (row, id) in build_ids.iter().enumerate() {
                if matched_build[row] {
                    rows.push(vec![*id]);
                }
            }
        }
        JoinKind::RightAnti => {
            for (row, id) in build_ids.iter().enumerate() {
                if !matched_build[row] {
                    rows.push(vec![*id]);
                }
            }
        }
        _ => {}
    }
    rows.sort();
    rows
}

fn actual(chunks: &[DataChunkView]) -> Vec<Vec<Option<i64>>> {
    let mut rows = chunks.iter().flat_map(|chunk| {
        (0..chunk.num_rows()).map(move |row| {
            (0..chunk.num_columns()).map(|column| {
                chunk.resolve(column, row).unwrap().and_then(|(array, index)| {
                    let values = array.as_any().downcast_ref::<Int64Array>().unwrap();
                    values.is_valid(index).then(|| values.value(index))
                })
            }).collect::<Vec<_>>()
        })
    }).collect::<Vec<_>>();
    rows.sort();
    rows
}

#[test]
fn resumable_join_kinds_match_scalar_oracle_for_nulls_duplicates_and_empty_inputs() {
    let kinds = [
        JoinKind::Inner, JoinKind::Left, JoinKind::Right, JoinKind::Full,
        JoinKind::Semi, JoinKind::Anti, JoinKind::NullAwareAnti,
        JoinKind::RightSemi, JoinKind::RightAnti, JoinKind::Cross,
    ];
    let probes = [vec![], vec![None], vec![Some(7)], vec![Some(9), Some(7), None]];
    let builds = [vec![], vec![None], vec![Some(7), Some(7), None, Some(8)]];

    for kind in kinds {
        for probe in &probes {
            for build in &builds {
                let outputs = match kind {
                    JoinKind::Semi | JoinKind::Anti | JoinKind::NullAwareAnti =>
                        vec![JoinOutput::Probe(1)],
                    JoinKind::RightSemi | JoinKind::RightAnti => vec![JoinOutput::Build(1)],
                    _ => vec![JoinOutput::Probe(1), JoinOutput::Build(1)],
                };
                let output = execute(
                    plan(kind, kind == JoinKind::Cross, outputs, None),
                    view(build, &ids(200, build.len())),
                    vec![view(probe, &ids(100, probe.len()))],
                    None,
                ).expect("execute resumable join");
                assert_eq!(actual(&output), oracle(kind, probe, build),
                    "{kind:?}: probe={probe:?}, build={build:?}");
            }
        }
    }
}

fn ids(base: i64, count: usize) -> Vec<Option<i64>> {
    (0..count).map(|row| Some(base + row as i64)).collect()
}
