//! One line of text to a stream that several processes write to: the standard error of a
//! worker, which its child processes share.

use std::io::{self, Write};

/// Writes `line` and its line break to `writer` with one write call.
///
/// `writeln!` on the standard error makes two calls, the text and then the line break, and a
/// line of another process can come between them: one line then holds two records.
///
/// What one call guarantees depends on the stream:
/// - a file opened for append: no other line comes into this one, at any length;
/// - a pipe: the same up to `PIPE_BUF` bytes with the line break (4,096 on Linux, 512 on
///   macOS). The system can split a longer line, and part of another line can come between.
///   Lines of the statement log can pass 4,096 bytes: 60 of 3,938 in a run of a Python
///   worker with JSON lines, all of one statement. The longest of 192 other lines had 533.
///
/// Errors: the error of the writer. A part of the line can be written then.
pub fn write_line(writer: &mut impl Write, mut line: String) -> io::Result<()> {
    line.push('\n');
    writer.write_all(line.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Keeps the bytes of each write call apart.
    #[derive(Default)]
    struct Calls(Vec<Vec<u8>>);

    impl Write for Calls {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.push(bytes.to_vec());
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_line_and_its_line_break_are_one_write_call() {
        let mut calls = Calls::default();
        write_line(&mut calls, "the first".to_owned()).expect("the writer takes it");
        write_line(&mut calls, "x".repeat(20_000)).expect("the writer takes it");

        let ends: Vec<(usize, Option<&u8>)> = calls
            .0
            .iter()
            .map(|bytes| (bytes.len(), bytes.last()))
            .collect();
        assert_eq!(ends, vec![(10, Some(&b'\n')), (20_001, Some(&b'\n'))]);
    }
}
