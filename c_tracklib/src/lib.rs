//! C ABI over tracklib's reader. See include/tracklib.h for the contract.

use std::os::raw::c_char;
use std::ptr;

use tracklib::read::section::Section;
use tracklib::read::track::TrackReader;
use tracklib::schema::{DataType, FieldDefinition, Schema};
use tracklib::types::FieldValue;

#[repr(C)]
pub struct TracklibPoints {
    pub len: usize,
    pub x: *mut f64,
    pub y: *mut f64,
    pub e: *mut f64,
    pub d: *mut f64,
    pub encrypted_sections: u32,
}

impl TracklibPoints {
    const EMPTY: TracklibPoints = TracklibPoints {
        len: 0,
        x: ptr::null_mut(),
        y: ptr::null_mut(),
        e: ptr::null_mut(),
        d: ptr::null_mut(),
        encrypted_sections: 0,
    };
}

/// Columns read in Rust form, before they are handed over as raw arrays.
#[derive(Default, Debug, PartialEq)]
pub struct Points {
    pub x: Vec<f64>,
    pub y: Vec<f64>,
    pub e: Vec<f64>,
    pub d: Vec<f64>,
    pub encrypted_sections: u32,
}

fn position_schema() -> Schema {
    // Scales must match how the writer (Rwgps::TracklibHelper::FIELDS in the
    // Rails app) defines these fields, or the reader skips them.
    Schema::with_fields(vec![
        FieldDefinition::new("x", DataType::F64 { scale: 6 }),
        FieldDefinition::new("y", DataType::F64 { scale: 6 }),
        FieldDefinition::new("e", DataType::F64 { scale: 1 }),
        FieldDefinition::new("d", DataType::F64 { scale: 1 }),
    ])
}

/// Reads x/y/e/d for every point of every standard section, in order.
pub fn read_points(data: &[u8]) -> Result<Points, String> {
    let track = TrackReader::new(data).map_err(|e| format!("invalid tracklib file: {e:?}"))?;
    let schema = position_schema();
    let mut out = Points::default();
    for i in 0..track.section_count() {
        let section = match track.section(i) {
            Some(Section::Standard(s)) => s,
            Some(Section::Encrypted(_)) => {
                out.encrypted_sections += 1;
                continue;
            }
            None => return Err(format!("section {i} missing")),
        };
        let mut reader = section
            .reader_for_schema(&schema)
            .map_err(|e| format!("section {i}: {e:?}"))?;
        while let Some(columns) = reader.open_column_iter() {
            let mut row = [f64::NAN; 4];
            for col in columns {
                let (def, value) = col.map_err(|e| format!("section {i}: {e:?}"))?;
                let slot = match def.name() {
                    "x" => 0,
                    "y" => 1,
                    "e" => 2,
                    "d" => 3,
                    _ => continue,
                };
                if let Some(FieldValue::F64(v)) = value {
                    row[slot] = v;
                }
            }
            out.x.push(row[0]);
            out.y.push(row[1]);
            out.e.push(row[2]);
            out.d.push(row[3]);
        }
    }
    Ok(out)
}

fn leak(v: Vec<f64>) -> *mut f64 {
    if v.is_empty() {
        return ptr::null_mut();
    }
    Box::into_raw(v.into_boxed_slice()) as *mut f64
}

unsafe fn reclaim(p: *mut f64, len: usize) {
    if !p.is_null() && len > 0 {
        drop(Box::from_raw(ptr::slice_from_raw_parts_mut(p, len)));
    }
}

unsafe fn write_err(err: *mut c_char, errlen: usize, msg: &str) {
    if err.is_null() || errlen == 0 {
        return;
    }
    let n = msg.len().min(errlen - 1);
    ptr::copy_nonoverlapping(msg.as_ptr(), err as *mut u8, n);
    *err.add(n) = 0;
}

/// # Safety
/// `data` must point to `len` readable bytes (or be NULL with len 0), `out`
/// must be a valid pointer, and `err` NULL or `errlen` writable bytes.
#[no_mangle]
pub unsafe extern "C" fn tracklib_read_points(
    data: *const u8,
    len: usize,
    out: *mut TracklibPoints,
    err: *mut c_char,
    errlen: usize,
) -> i32 {
    if out.is_null() {
        write_err(err, errlen, "out is NULL");
        return 1;
    }
    *out = TracklibPoints::EMPTY;
    if data.is_null() {
        write_err(err, errlen, "data is NULL");
        return 1;
    }
    let bytes = std::slice::from_raw_parts(data, len);
    let result = std::panic::catch_unwind(|| read_points(bytes));
    match result {
        Ok(Ok(p)) => {
            let n = p.x.len();
            *out = TracklibPoints {
                len: n,
                x: leak(p.x),
                y: leak(p.y),
                e: leak(p.e),
                d: leak(p.d),
                encrypted_sections: p.encrypted_sections,
            };
            0
        }
        Ok(Err(msg)) => {
            write_err(err, errlen, &msg);
            2
        }
        Err(_) => {
            write_err(err, errlen, "tracklib panicked");
            3
        }
    }
}

/// # Safety
/// `p` must be NULL or a struct filled by `tracklib_read_points`.
#[no_mangle]
pub unsafe extern "C" fn tracklib_points_free(p: *mut TracklibPoints) {
    if p.is_null() {
        return;
    }
    let pts = &mut *p;
    reclaim(pts.x, pts.len);
    reclaim(pts.y, pts.len);
    reclaim(pts.e, pts.len);
    reclaim(pts.d, pts.len);
    *pts = TracklibPoints::EMPTY;
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracklib::schema::{DataType, FieldDefinition, Schema};
    use tracklib::write::section::writer::ColumnWriter;
    use tracklib::write::section::{encrypted, standard, Section as WSection, SectionWrite};
    use tracklib::write::track::write_track;

    // The Rails writer's schema carries more columns than we read; S stands in
    // for them so the test proves extra columns are skipped.
    fn schema() -> Schema {
        Schema::with_fields(vec![
            FieldDefinition::new("x", DataType::F64 { scale: 6 }),
            FieldDefinition::new("y", DataType::F64 { scale: 6 }),
            FieldDefinition::new("e", DataType::F64 { scale: 1 }),
            FieldDefinition::new("d", DataType::F64 { scale: 1 }),
            FieldDefinition::new("S", DataType::U64),
        ])
    }

    type Row = (Option<f64>, Option<f64>, Option<f64>, Option<f64>);

    fn fill<S: SectionWrite>(section: &mut S, rows: &[Row]) {
        for &(x, y, e, d) in rows {
            let mut rb = section.open_row_builder();
            let mut i = 0;
            while let Some(cw) = rb.next_column_writer() {
                match cw {
                    ColumnWriter::F64ColumnWriter(w) => {
                        let v = [x, y, e, d][i];
                        w.write(v.as_ref()).unwrap();
                    }
                    ColumnWriter::U64ColumnWriter(w) => w.write(Some(&7)).unwrap(),
                    _ => unreachable!(),
                }
                i += 1;
            }
        }
    }

    fn std_section(rows: &[Row]) -> WSection {
        let mut s = standard::Section::new(schema());
        fill(&mut s, rows);
        WSection::Standard(s)
    }

    fn write(sections: &[&WSection]) -> Vec<u8> {
        let mut buf = vec![];
        write_track(&mut buf, &[], sections).unwrap();
        buf
    }

    fn same(a: &[f64], b: &[f64]) -> bool {
        a.len() == b.len()
            && a.iter()
                .zip(b)
                .all(|(p, q)| (p.is_nan() && q.is_nan()) || (p - q).abs() < 1e-9)
    }

    #[test]
    fn reads_positions_and_marks_missing_as_nan() {
        let buf = write(&[&std_section(&[
            (Some(-122.5), Some(45.5), Some(12.3), Some(0.0)),
            (Some(-122.4), Some(45.6), None, Some(150.5)),
            (None, None, None, None),
        ])]);
        let p = read_points(&buf).unwrap();
        assert!(same(&p.x, &[-122.5, -122.4, f64::NAN]));
        assert!(same(&p.y, &[45.5, 45.6, f64::NAN]));
        assert!(same(&p.e, &[12.3, f64::NAN, f64::NAN]));
        assert!(same(&p.d, &[0.0, 150.5, f64::NAN]));
        assert_eq!(p.encrypted_sections, 0);
    }

    #[test]
    fn skips_encrypted_sections_and_keeps_order() {
        let key = [7u8; 32];
        let mut enc = encrypted::Section::new(&key, schema()).unwrap();
        fill(&mut enc, &[(Some(1.0), Some(1.0), None, None)]);
        let buf = write(&[
            &std_section(&[(Some(10.0), Some(20.0), None, Some(0.0))]),
            &WSection::Encrypted(enc),
            &std_section(&[(Some(11.0), Some(21.0), None, Some(300.0))]),
        ]);
        let p = read_points(&buf).unwrap();
        assert!(same(&p.x, &[10.0, 11.0]));
        assert!(same(&p.d, &[0.0, 300.0]));
        assert_eq!(p.encrypted_sections, 1);
    }

    #[test]
    fn section_without_columns_has_no_points() {
        let mut empty_points = standard::Section::new(Schema::with_fields(vec![]));
        for _ in 0..1000 {
            empty_points.open_row_builder();
        }
        let buf = write(&[
            &WSection::Standard(empty_points),
            &std_section(&[(Some(10.0), Some(20.0), None, Some(0.0))]),
        ]);
        let p = read_points(&buf).unwrap();
        assert!(same(&p.x, &[10.0]));
    }

    #[test]
    fn rejects_garbage() {
        assert!(read_points(b"not a track").is_err());
    }

    #[test]
    fn c_abi_round_trip_and_free() {
        let buf = write(&[&std_section(&[
            (Some(-122.5), Some(45.5), Some(12.3), Some(0.0)),
            (Some(-122.4), Some(45.6), Some(13.0), Some(150.5)),
        ])]);
        let mut out = TracklibPoints::EMPTY;
        let mut err = [0 as c_char; 64];
        let rc = unsafe {
            tracklib_read_points(
                buf.as_ptr(),
                buf.len(),
                &mut out,
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert_eq!(rc, 0);
        assert_eq!(out.len, 2);
        let y = unsafe { std::slice::from_raw_parts(out.y, out.len) };
        assert!(same(y, &[45.5, 45.6]));
        unsafe { tracklib_points_free(&mut out) };
        assert!(out.x.is_null() && out.len == 0);
        unsafe { tracklib_points_free(&mut out) }; // second free is a no-op

        let rc = unsafe {
            tracklib_read_points(b"junk".as_ptr(), 4, &mut out, err.as_mut_ptr(), err.len())
        };
        assert_ne!(rc, 0);
        let msg = unsafe { std::ffi::CStr::from_ptr(err.as_ptr()) }
            .to_str()
            .unwrap();
        assert!(msg.starts_with("invalid tracklib file"), "{msg}");
        assert!(out.x.is_null());
    }

    #[test]
    fn c_abi_reports_every_truncation_as_an_error() {
        let key = [7u8; 32];
        let mut enc = encrypted::Section::new(&key, schema()).unwrap();
        fill(&mut enc, &[(Some(1.0), Some(1.0), None, None)]);
        let buf = write(&[
            &std_section(&[(Some(10.0), Some(20.0), None, Some(0.0))]),
            &WSection::Encrypted(enc),
            &std_section(&[(Some(11.0), Some(21.0), None, Some(300.0))]),
        ]);
        let mut out = TracklibPoints::EMPTY;
        let mut err = [0 as c_char; 64];
        for len in 0..buf.len() {
            err[0] = 0;
            let rc = unsafe {
                tracklib_read_points(buf.as_ptr(), len, &mut out, err.as_mut_ptr(), err.len())
            };
            // 2 is a reported error. 3 would be a panic that catch_unwind had to stop.
            assert_eq!(rc, 2, "truncated to {len} of {} bytes", buf.len());
            assert_ne!(err[0], 0);
            assert!(out.x.is_null());
        }
        let rc = unsafe {
            tracklib_read_points(
                buf.as_ptr(),
                buf.len(),
                &mut out,
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert_eq!(rc, 0);
        assert_eq!(out.len, 2);
        unsafe { tracklib_points_free(&mut out) };
    }
}
