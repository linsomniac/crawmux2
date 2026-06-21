//! The built-in xterm-compatible 256-color palette (§7.3). The host resolves a
//! backend's palette **index** to a concrete [`Rgb`] so no palette dependency
//! rides the wire. `libghostty-vt` resolves internally; the pure-Rust backends
//! (`vt100`/`alacritty_terminal`) report indices, which this resolves.

use crawmux_core::grid::Rgb;

/// The 16 standard ANSI colors (xterm defaults), indices 0–15.
const ANSI_16: [(u8, u8, u8); 16] = [
    (0, 0, 0),
    (128, 0, 0),
    (0, 128, 0),
    (128, 128, 0),
    (0, 0, 128),
    (128, 0, 128),
    (0, 128, 128),
    (192, 192, 192),
    (128, 128, 128),
    (255, 0, 0),
    (0, 255, 0),
    (255, 255, 0),
    (0, 0, 255),
    (255, 0, 255),
    (0, 255, 255),
    (255, 255, 255),
];

/// The 6 component levels of the 6×6×6 color cube (indices 16–231).
const CUBE: [u8; 6] = [0, 95, 135, 175, 215, 255];

/// The host's built-in default foreground (absent any `OSC 10` override).
pub const DEFAULT_FG: Rgb = Rgb::new(229, 229, 229);
/// The host's built-in default background (absent any `OSC 11` override).
pub const DEFAULT_BG: Rgb = Rgb::new(0, 0, 0);
/// The host's built-in default cursor color (absent any `OSC 12` override).
pub const DEFAULT_CURSOR: Rgb = Rgb::new(229, 229, 229);

/// Resolve an xterm 256-color palette index to a concrete [`Rgb`].
#[must_use]
pub fn xterm_256(idx: u8) -> Rgb {
    match idx {
        0..=15 => {
            let (r, g, b) = ANSI_16[idx as usize];
            Rgb::new(r, g, b)
        }
        16..=231 => {
            let i = idx - 16;
            let r = CUBE[(i / 36) as usize];
            let g = CUBE[((i / 6) % 6) as usize];
            let b = CUBE[(i % 6) as usize];
            Rgb::new(r, g, b)
        }
        232..=255 => {
            // 24-step grayscale ramp: 8, 18, …, 238.
            let v = 8 + (idx - 232) * 10;
            Rgb::new(v, v, v)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ansi_16_endpoints() {
        assert_eq!(xterm_256(0), Rgb::new(0, 0, 0));
        assert_eq!(xterm_256(15), Rgb::new(255, 255, 255));
        assert_eq!(xterm_256(9), Rgb::new(255, 0, 0)); // bright red
    }

    #[test]
    fn color_cube() {
        assert_eq!(xterm_256(16), Rgb::new(0, 0, 0)); // cube origin
        assert_eq!(xterm_256(231), Rgb::new(255, 255, 255)); // cube max
        assert_eq!(xterm_256(196), Rgb::new(255, 0, 0)); // pure red in the cube
        assert_eq!(xterm_256(21), Rgb::new(0, 0, 255)); // pure blue
    }

    #[test]
    fn grayscale_ramp() {
        assert_eq!(xterm_256(232), Rgb::new(8, 8, 8));
        assert_eq!(xterm_256(255), Rgb::new(238, 238, 238));
    }
}
