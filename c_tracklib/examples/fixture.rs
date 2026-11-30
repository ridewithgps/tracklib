//! Writes the small RWTF file the Go binding tests decode:
//! `cargo run --example fixture -- out.rwtf`.
//!
//! Three standard points, an encrypted section of one point, then a fourth
//! standard point with no elevation and a fifth with no position at all.

use tracklib::schema::{DataType, FieldDefinition, Schema};
use tracklib::write::section::writer::ColumnWriter;
use tracklib::write::section::{encrypted, standard, Section, SectionWrite};
use tracklib::write::track::write_track;

type Row = (Option<f64>, Option<f64>, Option<f64>, Option<f64>);

fn schema() -> Schema {
    Schema::with_fields(vec![
        FieldDefinition::new("x", DataType::F64 { scale: 6 }),
        FieldDefinition::new("y", DataType::F64 { scale: 6 }),
        FieldDefinition::new("e", DataType::F64 { scale: 1 }),
        FieldDefinition::new("d", DataType::F64 { scale: 1 }),
    ])
}

fn fill<S: SectionWrite>(s: &mut S, rows: &[Row]) {
    for &(x, y, e, d) in rows {
        let mut rb = s.open_row_builder();
        let mut i = 0;
        while let Some(ColumnWriter::F64ColumnWriter(w)) = rb.next_column_writer() {
            w.write([x, y, e, d][i].as_ref()).unwrap();
            i += 1;
        }
    }
}

fn main() {
    let path = std::env::args().nth(1).expect("usage: fixture OUT.rwtf");
    let mut a = standard::Section::new(schema());
    fill(
        &mut a,
        &[
            (Some(-122.676483), Some(45.523064), Some(15.2), Some(0.0)),
            (Some(-122.675), Some(45.524), Some(16.0), Some(150.3)),
            (Some(-122.674), Some(45.525), Some(17.5), Some(285.1)),
        ],
    );
    let mut enc = encrypted::Section::new(&[9u8; 32], schema()).unwrap();
    fill(
        &mut enc,
        &[(Some(-122.673), Some(45.526), Some(18.0), Some(420.0))],
    );
    let mut b = standard::Section::new(schema());
    fill(
        &mut b,
        &[
            (Some(-122.672), Some(45.527), None, Some(560.4)),
            (None, None, None, None),
        ],
    );
    let mut buf = vec![];
    write_track(
        &mut buf,
        &[],
        &[
            &Section::Standard(a),
            &Section::Encrypted(enc),
            &Section::Standard(b),
        ],
    )
    .unwrap();
    std::fs::write(path, buf).unwrap();
}
