use super::data_table::{parse_data_table, DataTableEntry};
use super::header::{parse_header, Header};
use super::metadata::parse_metadata;
use super::section::Section;
use crate::error::{Result, TracklibError};
use crate::types::MetadataEntry;

#[cfg_attr(test, derive(Debug))]
pub struct TrackReader<'a> {
    header: Header,
    metadata_entries: Vec<MetadataEntry>,
    data_table: Vec<DataTableEntry>,
    data_start: &'a [u8],
}

impl<'a> TrackReader<'a> {
    pub fn new(data: &'a [u8]) -> Result<Self> {
        let (_, header) = parse_header(data)?;
        let metadata_bytes =
            data.get(usize::from(header.metadata_offset())..)
                .ok_or(TracklibError::ParseIncompleteError {
                    needed: nom::Needed::Unknown,
                })?;
        let (_, metadata_entries) = parse_metadata(metadata_bytes)?;
        let data_table_bytes =
            data.get(usize::from(header.data_offset())..)
                .ok_or(TracklibError::ParseIncompleteError {
                    needed: nom::Needed::Unknown,
                })?;
        let (data_start, mut data_table) = parse_data_table(data_table_bytes)?;

        // section() and SectionIter slice data_start by offset and size without checking again.
        let sections_in_range = data_table
            .iter()
            .all(|entry| matches!(entry.offset().checked_add(entry.size()), Some(end) if end <= data_start.len()));
        if !sections_in_range {
            return Err(TracklibError::ParseIncompleteError {
                needed: nom::Needed::Unknown,
            });
        }

        // A section that claims rows but has no columns holds no values, and no bytes back the count,
        // so a reader that built a row for each would be trusting a bare number. Skip such sections.
        data_table.retain(|entry| entry.rows() == 0 || !entry.schema_entries().is_empty());

        Ok(Self {
            header,
            metadata_entries,
            data_table,
            data_start,
        })
    }

    pub fn file_version(&self) -> u8 {
        self.header.file_version()
    }

    pub fn creator_version(&self) -> u8 {
        self.header.creator_version()
    }

    pub fn metadata(&self) -> &[MetadataEntry] {
        &self.metadata_entries
    }

    pub fn section(&self, index: usize) -> Option<Section<'_>> {
        let section_data_table_entry = self.data_table.get(index)?;
        let data = &self.data_start
            [section_data_table_entry.offset()..section_data_table_entry.offset() + section_data_table_entry.size()];
        Some(crate::read::section::Section::new(data, section_data_table_entry))
    }

    pub fn sections(&self) -> SectionIter<'_> {
        SectionIter {
            data: self.data_start,
            entries: &self.data_table,
        }
    }

    pub fn section_count(&self) -> usize {
        self.data_table.len()
    }
}

pub struct SectionIter<'a> {
    data: &'a [u8],
    entries: &'a [DataTableEntry],
}

impl<'a> Iterator for SectionIter<'a> {
    type Item = Section<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some((section_data_table_entry, rest)) = self.entries.split_first() {
            self.entries = rest;
            let data = &self.data[section_data_table_entry.offset()
                ..section_data_table_entry.offset() + section_data_table_entry.size()];
            Some(Section::new(data, section_data_table_entry))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consts::{CRC16, CRC32, RWTFMAGIC};
    use crate::read::section::reader::SectionReader;
    use crate::read::section::SectionRead;
    use crate::schema::*;
    use crate::types::{FieldValue, SectionEncoding, TrackType};
    use crate::write::section::writer::ColumnWriter;
    use crate::write::section::{encrypted, standard, Section as WriteSection, SectionWrite};
    use crate::write::track::write_track;
    use assert_matches::assert_matches;

    // Opens the track, then every section, row and column, the way a consumer would.
    fn read_everything(buf: &[u8], key_material: &[u8]) -> Result<()> {
        fn drain(mut section_reader: SectionReader) -> Result<()> {
            while let Some(columniter) = section_reader.open_column_iter() {
                for column_result in columniter {
                    column_result?;
                }
            }
            Ok(())
        }

        let track = TrackReader::new(buf)?;
        for section in track.sections() {
            match section {
                Section::Standard(section) => drain(section.reader()?)?,
                Section::Encrypted(mut section) => drain(section.reader(key_material)?)?,
            }
        }
        for i in 0..track.section_count() {
            assert!(track.section(i).is_some());
        }
        Ok(())
    }

    #[test]
    fn test_truncated_track_is_an_error_at_every_length() {
        fn write_rows<S: SectionWrite>(section: &mut S) {
            for i in 0..3 {
                let mut rowbuilder = section.open_row_builder();
                while let Some(cw) = rowbuilder.next_column_writer() {
                    match cw {
                        ColumnWriter::F64ColumnWriter(cwi) => assert!(cwi.write(Some(&(45.5 + f64::from(i)))).is_ok()),
                        ColumnWriter::StringColumnWriter(cwi) => assert!(cwi.write(Some("hey")).is_ok()),
                        ColumnWriter::U64ArrayColumnWriter(cwi) => assert!(cwi.write(Some(&[12, 10, 13])).is_ok()),
                        _ => unreachable!(),
                    }
                }
            }
        }

        let key_material = crate::util::random_key_material();
        let schema = Schema::with_fields(vec![
            FieldDefinition::new("f64", DataType::F64 { scale: 7 }),
            FieldDefinition::new("string", DataType::String),
            FieldDefinition::new("u64 array", DataType::U64Array),
        ]);
        let mut section1 = standard::Section::new(schema.clone());
        write_rows(&mut section1);
        let mut section2 = encrypted::Section::new(&key_material, schema).unwrap();
        write_rows(&mut section2);
        let mut buf = vec![];
        assert!(write_track(
            &mut buf,
            &[],
            &[&WriteSection::Standard(section1), &WriteSection::Encrypted(section2)]
        )
        .is_ok());

        assert_matches!(read_everything(&buf, &key_material), Ok(()));
        for len in 0..buf.len() {
            assert!(
                read_everything(&buf[..len], &key_material).is_err(),
                "truncated to {len} of {} bytes",
                buf.len()
            );
        }
    }

    #[test]
    fn test_sections_without_columns_are_skipped() {
        fn write_rows<S: SectionWrite>(section: &mut S, rows: i64) {
            for i in 0..rows {
                let mut rowbuilder = section.open_row_builder();
                while let Some(cw) = rowbuilder.next_column_writer() {
                    match cw {
                        ColumnWriter::I64ColumnWriter(cwi) => assert!(cwi.write(Some(&i)).is_ok()),
                        _ => unreachable!(),
                    }
                }
            }
        }

        let key_material = crate::util::random_key_material();
        let no_columns = Schema::with_fields(vec![]);
        let one_column = Schema::with_fields(vec![FieldDefinition::new("a", DataType::I64)]);
        let mut empty_standard = standard::Section::new(no_columns.clone());
        write_rows(&mut empty_standard, 1000);
        let mut real_standard = standard::Section::new(one_column.clone());
        write_rows(&mut real_standard, 2);
        let mut empty_encrypted = encrypted::Section::new(&key_material, no_columns).unwrap();
        write_rows(&mut empty_encrypted, 1000);
        let mut real_encrypted = encrypted::Section::new(&key_material, one_column).unwrap();
        write_rows(&mut real_encrypted, 3);
        let no_rows = standard::Section::new(Schema::with_fields(vec![]));
        let mut buf = vec![];
        assert!(write_track(
            &mut buf,
            &[],
            &[
                &WriteSection::Standard(empty_standard),
                &WriteSection::Standard(real_standard),
                &WriteSection::Encrypted(empty_encrypted),
                &WriteSection::Encrypted(real_encrypted),
                &WriteSection::Standard(no_rows),
            ]
        )
        .is_ok());

        // The sections after a skipped one still read from the right bytes, and a section that
        // claims no rows is left alone.
        let track = assert_matches!(TrackReader::new(&buf), Ok(track) => track);
        assert_eq!(track.section_count(), 3);
        assert_eq!(track.sections().count(), 3);
        assert_matches!(track.section(0), Some(Section::Standard(section)) => assert_eq!(section.rows(), 2));
        assert_matches!(track.section(1), Some(Section::Encrypted(section)) => assert_eq!(section.rows(), 3));
        assert_matches!(track.section(2), Some(Section::Standard(section)) => assert_eq!(section.rows(), 0));
        assert_matches!(read_everything(&buf, &key_material), Ok(()));
    }

    #[test]
    fn test_corrupt_sizes_are_an_error() {
        let leb = |v: u64| {
            let mut out = vec![];
            leb128::write::unsigned(&mut out, v).unwrap();
            out
        };
        let with_crc32 = |bytes: &[u8]| [bytes, &CRC32.checksum(bytes).to_le_bytes()].concat();

        // A data table of standard sections with one row each, from (section size, [(column type tag, column size)]).
        let data_table = |sections: &[(u64, &[(u8, u64)])]| {
            let mut out = vec![u8::try_from(sections.len()).unwrap()];
            for (size, columns) in sections {
                out.push(0x00); // section encoding = standard
                out.extend(leb(1)); // point count
                out.extend(leb(*size));
                out.extend([0x00, u8::try_from(columns.len()).unwrap()]); // schema version, field count
                for (type_tag, column_size) in *columns {
                    out.extend([*type_tag, 0x01, b'a']); // field type, name length, name
                    out.extend(leb(*column_size));
                }
            }
            out
        };

        let header = |metadata_offset: u16, data_offset: u16| {
            let mut buf = RWTFMAGIC.to_vec();
            buf.extend([0x01, 0x00, 0x00, 0x00]); // file version, reserve
            buf.extend([0x00, 0x00, 0x00, 0x00]); // creator version, reserve
            buf.extend(metadata_offset.to_le_bytes());
            buf.extend(data_offset.to_le_bytes());
            buf.extend([0x00, 0x00]); // reserve
            buf.extend(CRC16.checksum(&buf).to_le_bytes());
            buf.extend([0x00, 0x40, 0xBF]); // zero metadata entries, crc
            buf
        };

        // A whole file around that data table, with valid header, metadata and data table CRCs.
        let read = |sections: &[(u64, &[(u8, u64)])], data: &[u8]| {
            let mut buf = header(0x18, 0x1B);
            let data_table = data_table(sections);
            buf.extend(&data_table);
            buf.extend(CRC16.checksum(&data_table).to_le_bytes());
            buf.extend(data);
            read_everything(&buf, &[])
        };

        const I64: u8 = 0x00;
        const BOOL_ARRAY: u8 = 0x21;
        const U64_ARRAY: u8 = 0x22;
        const BYTE_ARRAY: u8 = 0x23;
        // One row: a presence column and a single I64 column, 5 bytes each with their CRCs.
        let data = [with_crc32(&[0b00000001]), with_crc32(&[0x2A])].concat();
        assert_matches!(read(&[(10, &[(I64, 5)])], &data), Ok(()));

        // Section size runs past the end of the file.
        assert_matches!(
            read(&[(11, &[(I64, 5)])], &data),
            Err(TracklibError::ParseIncompleteError { .. })
        );
        assert_matches!(
            read(&[(u64::MAX, &[(I64, 5)])], &data),
            Err(TracklibError::ParseIncompleteError { .. })
        );

        // The second section's offset is near usize::MAX, then one whose offset + size overflows.
        assert_matches!(
            read(&[(u64::MAX - 5, &[(I64, 5)]), (10, &[(I64, 5)])], &data),
            Err(TracklibError::ParseIncompleteError { .. })
        );
        assert_matches!(
            read(&[(10, &[(I64, 5)]), (u64::MAX, &[(I64, 5)])], &data),
            Err(TracklibError::ParseIncompleteError { .. })
        );

        // Column size runs past the end of the section.
        assert_matches!(
            read(&[(10, &[(I64, 6)])], &data),
            Err(TracklibError::ParseIncompleteError { .. })
        );
        assert_matches!(
            read(&[(10, &[(I64, u64::MAX)])], &data),
            Err(TracklibError::ParseIncompleteError { .. })
        );

        // The second column's offset is near usize::MAX, then one whose offset + size overflows.
        assert_matches!(
            read(&[(10, &[(I64, u64::MAX - 5), (I64, 10)])], &data),
            Err(TracklibError::ParseIncompleteError { .. })
        );
        assert_matches!(
            read(&[(10, &[(I64, 5), (I64, u64::MAX)])], &data),
            Err(TracklibError::ParseIncompleteError { .. })
        );

        // Column too small to hold its own CRC.
        assert_matches!(
            read(&[(10, &[(I64, 3)])], &data),
            Err(TracklibError::ParseIncompleteError { .. })
        );

        // Header offsets past the end of the file.
        assert_matches!(
            TrackReader::new(&header(0xFFFF, 0x1B)),
            Err(TracklibError::ParseIncompleteError { .. })
        );
        assert_matches!(
            TrackReader::new(&header(0x18, 0xFFFF)),
            Err(TracklibError::ParseIncompleteError { .. })
        );

        // An array claiming 2^62 elements, with a valid column CRC, must not preallocate for them.
        let data = [with_crc32(&[0b00000001]), with_crc32(&leb(1 << 62))].concat();
        for array_type in [BOOL_ARRAY, U64_ARRAY, BYTE_ARRAY] {
            assert_matches!(
                read(&[(18, &[(array_type, 13)])], &data),
                Err(TracklibError::ParseError { .. } | TracklibError::ParseIncompleteError { .. })
            );
        }
    }

    #[test]
    fn test_read_a_track() {
        let key_material = crate::util::random_key_material();

        #[rustfmt::skip]
        let header_bytes = &[
            0x89, // rwtfmagic
            0x52,
            0x57,
            0x54,
            0x46,
            0x0A,
            0x1A,
            0x0A,
            0x01, // file version
            0x00, // fv reserve
            0x00,
            0x00,
            0x00, // creator version
            0x00, // cv reserve
            0x00,
            0x00,
            0x18, // metadata table offset
            0x00,
            0x1F, // data offset
            0x00,
            0x00, // e reserve
            0x00,
            0x85, // header crc
            0xC8,
        ];

        #[rustfmt::skip]
        let metadata_bytes = &[
            0x01, // one entry
            0x00, // entry type: track_type
            0x02, // entry size
            0x02, // track type: segment
            0x05, // segment id
            0x86, // crc
            0x9C,
        ];

        #[rustfmt::skip]
        let data_table_bytes = &[
            0x02, // two sections

            // Data Table Section 1
            0x00, // section encoding = standard
            0x05, // leb128 point count
            0x33, // leb128 data size

            // Schema for Section 1
            0x00, // schema version
            0x03, // field count
            0x00, // first field type = I64
            0x01, // name len
            b'm', // name
            0x09, // leb128 data size
            0x10, // second field type = Bool
            0x01, // name len
            b'k', // name
            0x09, // leb128 data size
            0x20, // third field type = String
            0x01, // name len
            b'j', // name
            0x18, // leb128 data size

            // Data Table Section 2
            0x01, // section encoding = encrypted
            0x03, // leb128 point count
            0x4E, // leb128 data size

            // Schema for Section 2
            0x00, // schema version
            0x03, // field count
            0x00, // first field type = I64
            0x01, // name length
            b'a', // name
            0x07, // leb128 data size
            0x10, // second field type = Bool
            0x01, // name length
            b'b', // name
            0x06, // leb128 data size
            0x20, // third field type = String
            0x01, // name length
            b'c', // name
            0x12, // leb128 data size

            // Data Table CRC
            0x0D,
            0x90,
        ];

        #[rustfmt::skip]
        let data_section_1_bytes = &[
            // Presence Column
            0b00000111,
            0b00000111,
            0b00000111,
            0b00000111,
            0b00000111,
            0xF6, // crc
            0xF8,
            0x0D,
            0x73,

            // Data Column 1 = I64
            0x2A, // 42
            0x00, // no change
            0x00, // no change
            0x00, // no change
            0x00, // no change
            0xD0, // crc
            0x8D,
            0x79,
            0x68,

            // Data Column 2 = Bool
            0x01, // true
            0x01, // true
            0x01, // true
            0x01, // true
            0x01, // true
            0xB5, // crc
            0xC9,
            0x8F,
            0xFA,

            // Data Column 3 = String
            0x03, // length 3
            b'h',
            b'e',
            b'y',
            0x03, // length 3
            b'h',
            b'e',
            b'y',
            0x03, // length 3
            b'h',
            b'e',
            b'y',
            0x03, // length 3
            b'h',
            b'e',
            b'y',
            0x03, // length 3
            b'h',
            b'e',
            b'y',
            0x36, // crc
            0x71,
            0x24,
            0x0B,
        ];

        #[rustfmt::skip]
        let data_section_2_bytes = &[
            // Presence Column
            0b00000111,
            0b00000101,
            0b00000111,
            0x1A, // crc
            0x75,
            0xEA,
            0xC4,

            // Data Column 1 = I64
            0x01, // 1
            0x01, // 2
            0x02, // 4
            0xCA, // crc
            0xD4,
            0xD8,
            0x92,

            // Data Column 2 = Bool
            0x00, // false
            // None
            0x01, // true
            0x35, // crc
            0x86,
            0x89,
            0xFB,

            // Data Column 3 = String
            0x04, // length 4
            b'R',
            b'i',
            b'd',
            b'e',
            0x04, // length 4
            b'w',
            b'i',
            b't',
            b'h',
            0x03, // length 3
            b'G',
            b'P',
            b'S',
            0xA3, // crc
            0x02,
            0xEC,
            0x48,
        ];

        let mut buf = vec![];
        buf.extend_from_slice(header_bytes);
        buf.extend_from_slice(metadata_bytes);
        buf.extend_from_slice(data_table_bytes);
        buf.extend_from_slice(data_section_1_bytes);
        buf.extend_from_slice(&crate::util::encrypt(&key_material, data_section_2_bytes).unwrap());

        let track = assert_matches!(TrackReader::new(&buf), Ok(track) => track);

        assert_eq!(track.file_version(), 1);
        assert_eq!(track.creator_version(), 0);
        assert_eq!(track.section_count(), 2);
        assert_eq!(track.metadata().len(), 1);

        assert_matches!(track.metadata()[0], MetadataEntry::TrackType(TrackType::Segment(5)));

        let expected_section_0 = vec![
            vec![
                Some(FieldValue::I64(42)),
                Some(FieldValue::Bool(true)),
                Some(FieldValue::String("hey".to_string())),
            ],
            vec![
                Some(FieldValue::I64(42)),
                Some(FieldValue::Bool(true)),
                Some(FieldValue::String("hey".to_string())),
            ],
            vec![
                Some(FieldValue::I64(42)),
                Some(FieldValue::Bool(true)),
                Some(FieldValue::String("hey".to_string())),
            ],
            vec![
                Some(FieldValue::I64(42)),
                Some(FieldValue::Bool(true)),
                Some(FieldValue::String("hey".to_string())),
            ],
            vec![
                Some(FieldValue::I64(42)),
                Some(FieldValue::Bool(true)),
                Some(FieldValue::String("hey".to_string())),
            ],
        ];

        let expected_section_1 = vec![
            vec![
                Some(FieldValue::I64(1)),
                Some(FieldValue::Bool(false)),
                Some(FieldValue::String("Ride".to_string())),
            ],
            vec![
                Some(FieldValue::I64(2)),
                None,
                Some(FieldValue::String("with".to_string())),
            ],
            vec![
                Some(FieldValue::I64(4)),
                Some(FieldValue::Bool(true)),
                Some(FieldValue::String("GPS".to_string())),
            ],
        ];

        let sections = track
            .sections()
            .map(|section| {
                let mut v = vec![];
                match section {
                    Section::Standard(section) => {
                        let mut section_reader = section.reader()?;
                        while let Some(columniter) = section_reader.open_column_iter() {
                            v.push(
                                columniter
                                    .map(|column_result| {
                                        let (_field_def, field_value) = column_result.unwrap();
                                        field_value
                                    })
                                    .collect::<Vec<_>>(),
                            );
                        }
                    }
                    Section::Encrypted(mut section) => {
                        let mut section_reader = section.reader(&key_material)?;
                        while let Some(columniter) = section_reader.open_column_iter() {
                            v.push(
                                columniter
                                    .map(|column_result| {
                                        let (_field_def, field_value) = column_result.unwrap();
                                        field_value
                                    })
                                    .collect::<Vec<_>>(),
                            );
                        }
                    }
                }

                Ok(v)
            })
            .collect::<Result<Vec<_>>>();

        assert_matches!(sections , Ok(sections) => {
            assert_eq!(sections.len(), 2);
            assert_eq!(sections[0], expected_section_0);
            assert_eq!(sections[1], expected_section_1);
        });

        assert_matches!(track.section(0), Some(Section::Standard(section)) => {
            assert_eq!(section.encoding(), SectionEncoding::Standard);
            assert_eq!(section.rows(), 5);
            assert_eq!(section.schema(), Schema::with_fields(vec![
                FieldDefinition::new("m", DataType::I64),
                FieldDefinition::new("k", DataType::Bool),
                FieldDefinition::new("j", DataType::String),
            ]));
            assert_matches!(section.reader(), Ok(mut section_reader) => {
                let mut v = vec![];
                while let Some(columniter) = section_reader.open_column_iter() {
                    v.push(columniter
                           .map(|column_result| {
                               let (_field_def, field_value) = column_result.unwrap();
                               field_value
                           })
                           .collect::<Vec<_>>());
                }
                assert_eq!(v, expected_section_0);
            });
        });

        assert_matches!(track.section(1), Some(Section::Encrypted(mut section)) => {
            assert_eq!(section.encoding(), SectionEncoding::Encrypted);
            assert_eq!(section.rows(), 3);
            assert_eq!(section.schema(), Schema::with_fields(vec![
                FieldDefinition::new("a", DataType::I64),
                FieldDefinition::new("b", DataType::Bool),
                FieldDefinition::new("c", DataType::String),
            ]));
            assert_matches!(section.reader(&key_material), Ok(mut section_reader) => {
                let mut v = vec![];
                while let Some(columniter) = section_reader.open_column_iter() {
                    v.push(columniter
                           .map(|column_result| {
                               let (_field_def, field_value) = column_result.unwrap();
                               field_value
                           })
                           .collect::<Vec<_>>());
                }
                assert_eq!(v, expected_section_1);
            });
        });

        assert!(track.section(2).is_none());
    }
}
