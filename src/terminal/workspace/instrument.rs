use super::*;

// Each braille cell carries a 2 × 4 raster, roughly square pixels in a terminal.
fn orbit_row(width: u16, row: u16, phase: f32) -> String {
    let bits = [[1, 8], [2, 16], [4, 32], [64, 128]];
    (0..width)
        .map(|col| {
            let mut mask = 0u32;
            for (dy, pair) in bits.iter().enumerate() {
                for (dx, bit) in pair.iter().enumerate() {
                    let x = (col as f32 * 2. + dx as f32 - width as f32) / 13.;
                    let y = (row as f32 * 4. + dy as f32 - 15.5) / 13.;
                    let r = x * x + y * y;
                    let u = x * 0.96 - y * 0.28;
                    let v = y * 0.96 + x * 0.28;
                    let ring = (u / 2.12).powi(2) + (v / 0.53).powi(2);
                    let satellite =
                        (u - 2.12 * phase.cos()).powi(2) + (v - 0.53 * phase.sin()).powi(2) < 0.019;
                    let light = (-x - y * 0.7 + (1. - r).max(0.).sqrt() * 0.32).clamp(0., 1.);
                    let texture = ((dy * 7 + dx * 3 + usize::from(col) * 5 + usize::from(row) * 11)
                        % 17) as f32
                        / 17.;
                    let sphere = r < 1. && (r > 0.88 || texture < light * 0.77);
                    let visible = if v > 0. || r > 1. {
                        satellite
                            || (ring - 1.).abs() < 0.092
                            || (sphere && (ring - 1.).abs() > 0.26)
                    } else {
                        sphere
                    };
                    if visible {
                        mask |= *bit;
                    }
                }
            }
            char::from_u32(0x2800 + mask).unwrap()
        })
        .collect()
}

const DIGITS: [[u8; 5]; 10] = [
    [7, 5, 5, 5, 7],
    [2, 6, 2, 2, 7],
    [7, 1, 7, 4, 7],
    [7, 1, 7, 1, 7],
    [5, 5, 7, 1, 1],
    [7, 4, 7, 1, 7],
    [7, 4, 7, 5, 7],
    [7, 1, 2, 2, 2],
    [7, 5, 7, 5, 7],
    [7, 5, 7, 1, 7],
];

impl Frame {
    pub(super) fn orbit(&mut self, x: u16, y: u16, width: u16, phase: f32) -> Result<()> {
        for row in 0..8 {
            let glow = (phase * 1.6 - row as f32 * 0.45).cos() * 0.5 + 0.5;
            let tone = rgb(166 + (89. * glow) as u8, 60 + (70. * glow) as u8, 32);
            self.line(x, y + row, width, tone, &orbit_row(width, row, phase))?;
        }
        Ok(())
    }

    pub(super) fn dashboard(
        &mut self,
        x: u16,
        summary: &super::super::Summary,
        phase: f32,
        idle: bool,
    ) -> Result<u16> {
        let width = self.width.saturating_sub(x + 2);
        let counts = summary
            .counts
            .filter(|(a, b)| *a < 1000 && *b < 1000 && idle && self.height >= 19 && width >= 75);
        for (i, line) in summary.lines.iter().enumerate() {
            if i == 2 && counts.is_some() {
                break;
            }
            self.line(
                x,
                1 + i as u16,
                width,
                if i == 0 { TEXT } else { MUTED },
                line,
            )?;
        }
        self.line(x, 4, width, FOCUS, &"─".repeat(width.into()))?;
        if !idle || self.height < 19 {
            return Ok(6);
        }
        if let Some((devices, folders)) = counts {
            self.metric(x, 7, devices, "УСТРОЙСТВ")?;
            self.metric(x + width - 18, 7, folders, "ПАПОК")?;
        }
        let art_width = if counts.is_some() {
            (width - 40).min(54)
        } else {
            width.min(54)
        };
        let left = x + (width - art_width) / 2;
        self.orbit(left, 6, art_width, phase)?;
        Ok(15)
    }

    pub(super) fn metric(&mut self, x: u16, y: u16, value: usize, label: &str) -> Result<()> {
        let digits = format!("{value:02}");
        for (row, _) in DIGITS[0].iter().enumerate() {
            let mut line = String::new();
            for digit in digits.bytes() {
                let mask = DIGITS[(digit - b'0') as usize][row];
                for bit in [4, 2, 1] {
                    line.push(if mask & bit == 0 { ' ' } else { '●' });
                    line.push(' ');
                }
                line.push(' ');
            }
            self.line(x, y + row as u16, 26, TEXT, &line)?;
        }
        self.line(x, y + 6, 25, COPPER, label)
    }
}

#[test]
fn orbit_uses_one_cell_per_column_and_moves() {
    let render = |p| (0..8).map(|y| orbit_row(40, y, p)).collect::<Vec<_>>();
    let rows = render(0.);
    assert!(
        rows.iter()
            .all(|row| unicode_width::UnicodeWidthStr::width(row.as_str()) == 40)
    );
    assert_ne!(rows, render(0.9));
}
