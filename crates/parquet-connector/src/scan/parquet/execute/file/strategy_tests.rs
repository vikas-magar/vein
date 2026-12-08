use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::file::page_index::offset_index::PageLocation;

use super::cost::{
    DataCost, conditional_pass_fraction, eager_is_better, selected_page_bytes,
};

#[test]
fn late_decode_selectivity_is_conditional_on_static_page_pruning() {
    assert_eq!(conditional_pass_fraction(0.25, 0.5), Some(0.5));
    assert_eq!(conditional_pass_fraction(0.25, 1.0), Some(0.25));
    assert_eq!(conditional_pass_fraction(0.0, 0.5), Some(0.0));
    assert_eq!(conditional_pass_fraction(0.4, 0.3), None);
    assert_eq!(conditional_pass_fraction(0.25, 0.0), None);
}

#[test]
fn eager_wins_when_reusing_decoded_predicate_columns_saves_cost() {
    let eager = DataCost { compressed: 100, uncompressed: 200 };
    let late = DataCost { compressed: 140, uncompressed: 280 };
    assert!(eager_is_better(eager, late));
}

#[test]
fn selective_late_materialization_is_not_replaced_by_a_wider_decode() {
    let eager = DataCost { compressed: 100, uncompressed: 200 };
    let late = DataCost { compressed: 95, uncompressed: 190 };
    assert!(!eager_is_better(eager, late));
}

#[test]
fn eager_requires_a_clear_saving_without_regressing_the_other_cost() {
    let eager = DataCost { compressed: 80, uncompressed: 250 };
    let late = DataCost { compressed: 100, uncompressed: 200 };
    assert!(!eager_is_better(eager, late));
    assert!(!eager_is_better(
        DataCost { compressed: 95, uncompressed: 190 },
        DataCost { compressed: 100, uncompressed: 200 },
    ));
}

#[test]
fn empty_or_tied_estimates_do_not_claim_a_saving() {
    assert!(!eager_is_better(
        DataCost { compressed: 0, uncompressed: 0 },
        DataCost { compressed: 0, uncompressed: 0 },
    ));
    assert!(!eager_is_better(
        DataCost { compressed: 100, uncompressed: 200 },
        DataCost { compressed: 100, uncompressed: 200 },
    ));
}

#[test]
fn page_cost_uses_selected_data_pages_and_keeps_unknown_chunk_overhead() {
    let pages = [
        PageLocation { offset: 0, compressed_page_size: 10, first_row_index: 0 },
        PageLocation { offset: 10, compressed_page_size: 20, first_row_index: 100 },
    ];
    let first_page = RowSelection::from(vec![
        RowSelector::select(100),
        RowSelector::skip(100),
    ]);

    assert_eq!(selected_page_bytes(50, Some(&first_page), Some(&pages)), 30);
    assert_eq!(selected_page_bytes(50, None, Some(&pages)), 50);
    assert_eq!(selected_page_bytes(50, Some(&first_page), None), 50);
}
