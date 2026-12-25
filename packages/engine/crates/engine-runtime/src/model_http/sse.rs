use super::AttemptFailure;

// A terminal event can include the entire output. Bound an unfinished frame independently
// of the number of events or the size of the final assembled message.
const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct Frame {
    pub name: Vec<u8>,
    pub data: Vec<u8>,
}

#[derive(Default)]
pub(super) struct Decoder {
    line: Vec<u8>,
    name: Vec<u8>,
    data: Vec<u8>,
    data_seen: bool,
    size: usize,
    started: bool,
    skip_lf: bool,
}

impl Decoder {
    pub fn at_frame_boundary(&self) -> bool {
        self.size == 0
    }

    /// Take one complete frame, retaining partial lines across arbitrary network chunks.
    pub fn next(&mut self, input: &mut &[u8]) -> Result<Option<Frame>, AttemptFailure> {
        while !input.is_empty() {
            if std::mem::take(&mut self.skip_lf) && input[0] == b'\n' {
                *input = &input[1..];
                continue;
            }
            let line_end = input.iter().position(|&byte| matches!(byte, b'\n' | b'\r'));
            let count = line_end.unwrap_or(input.len());
            self.size = self
                .size
                .saturating_add(count + usize::from(line_end.is_some()));
            if self.size > MAX_FRAME_BYTES {
                return Err(AttemptFailure::invalid_stream());
            }
            self.line.extend_from_slice(&input[..count]);
            let Some(end) = line_end else {
                *input = &[];
                return Ok(None);
            };
            self.skip_lf = input[end] == b'\r';
            *input = &input[end + 1..];
            let frame = self.finish_line();
            self.line.clear();
            if frame.is_some() {
                return Ok(frame);
            }
        }
        Ok(None)
    }

    fn finish_line(&mut self) -> Option<Frame> {
        let mut line = self.line.as_slice();
        if !std::mem::replace(&mut self.started, true) {
            line = line.strip_prefix(b"\xef\xbb\xbf").unwrap_or(line);
        }
        if line.is_empty() {
            self.size = 0;
            let name = std::mem::take(&mut self.name);
            return std::mem::take(&mut self.data_seen).then(|| Frame {
                name,
                data: std::mem::take(&mut self.data),
            });
        }
        let colon = line
            .iter()
            .position(|&byte| byte == b':')
            .unwrap_or(line.len());
        let field = &line[..colon];
        let value = line.get(colon + 1..).unwrap_or_default();
        let value = value.strip_prefix(b" ").unwrap_or(value);
        match field {
            b"event" => {
                self.name.clear();
                self.name.extend_from_slice(value);
            }
            b"data" => {
                if self.data_seen {
                    self.data.push(b'\n');
                }
                self.data_seen = true;
                self.data.extend_from_slice(value);
            }
            _ => {}
        }
        None
    }
}
