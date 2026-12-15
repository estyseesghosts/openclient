//! Geist Black semantic tokens.
//!
//! These values are the Android default. Renderers refer to roles, not raw
//! hex values; the harness script mirrors the constants below and
//! `crates/design-tokens` remains the source for product screens.

/// An sRGB color with straight alpha.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Rgba {
    /// Red channel.
    pub red: u8,
    /// Green channel.
    pub green: u8,
    /// Blue channel.
    pub blue: u8,
    /// Alpha channel.
    pub alpha: u8,
}

impl Rgba {
    /// Builds a color from channels.
    #[must_use]
    pub const fn new(red: u8, green: u8, blue: u8, alpha: u8) -> Self {
        Self {
            red,
            green,
            blue,
            alpha,
        }
    }

    /// Builds an opaque color from `0xRRGGBB`.
    #[must_use]
    pub const fn hex(value: u32) -> Self {
        debug_assert!(value <= 0xFF_FFFF, "hex takes a 24-bit 0xRRGGBB value");
        Self::new(
            ((value >> 16) & 0xFF) as u8,
            ((value >> 8) & 0xFF) as u8,
            (value & 0xFF) as u8,
            0xFF,
        )
    }

    /// Channels in renderer order.
    #[must_use]
    pub const fn rgba8(self) -> [u8; 4] {
        [self.red, self.green, self.blue, self.alpha]
    }
}

/// Semantic color roles.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Colors {
    /// Window background.
    pub background: Rgba,
    /// Transcript/panel surface.
    pub surface: Rgba,
    /// Raised card or sheet.
    pub raised: Rgba,
    /// Primary text.
    pub text: Rgba,
    /// Secondary body text.
    pub text_secondary: Rgba,
    /// Muted metadata.
    pub text_muted: Rgba,
    /// Interactive accent.
    pub accent: Rgba,
    /// Focus ring.
    pub focus: Rgba,
    /// Success status.
    pub success: Rgba,
    /// Running/warning status.
    pub warning: Rgba,
    /// Failure status.
    pub danger: Rgba,
    /// Hairline border.
    pub border: Rgba,
    /// Selected-row fill.
    pub selection: Rgba,
}

/// Spacing, type and control metrics.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Metrics {
    /// 4 px.
    pub space_xs: u16,
    /// 8 px.
    pub space_sm: u16,
    /// 12 px.
    pub space_md: u16,
    /// 16 px.
    pub space_lg: u16,
    /// 11 px metadata.
    pub font_mini: u16,
    /// 13 px secondary.
    pub font_small: u16,
    /// 15 px body.
    pub font_regular: u16,
    /// 18 px title.
    pub font_title: u16,
    /// 22 px heading.
    pub font_heading: u16,
    /// 34 px compact control.
    pub control_compact: u16,
    /// 40 px regular control.
    pub control_regular: u16,
    /// 44 px touch target.
    pub control_touch: u16,
    /// 6 px corner radius.
    pub radius_small: u16,
    /// 10 px corner radius.
    pub radius_regular: u16,
    /// 12 px pane padding.
    pub pane_padding: u16,
}

/// One complete semantic theme.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Theme {
    /// Display name.
    pub name: &'static str,
    /// Color roles.
    pub colors: Colors,
    /// Metrics.
    pub metrics: Metrics,
}

/// The Android default.
pub const GEIST_BLACK: Theme = Theme {
    name: "Geist Black",
    colors: Colors {
        background: Rgba::hex(0x0B0B0E),
        surface: Rgba::hex(0x141419),
        raised: Rgba::hex(0x1C1C24),
        text: Rgba::hex(0xF2F2F6),
        text_secondary: Rgba::hex(0xD8D8E0),
        text_muted: Rgba::hex(0x9A9AA6),
        accent: Rgba::hex(0x6EA8FE),
        focus: Rgba::hex(0x8AB4F8),
        success: Rgba::hex(0x6FCF97),
        warning: Rgba::hex(0xF0A24B),
        danger: Rgba::hex(0xEB5757),
        border: Rgba::hex(0x2A2A33),
        selection: Rgba::hex(0x26324A),
    },
    metrics: Metrics {
        space_xs: 4,
        space_sm: 8,
        space_md: 12,
        space_lg: 16,
        font_mini: 11,
        font_small: 13,
        font_regular: 15,
        font_title: 18,
        font_heading: 22,
        control_compact: 34,
        control_regular: 40,
        control_touch: 44,
        radius_small: 6,
        radius_regular: 10,
        pane_padding: 12,
    },
};

#[cfg(test)]
mod tests {
    use super::Rgba;
    use super::GEIST_BLACK;

    #[test]
    fn hex_colors_are_opaque_and_in_channel_order() {
        assert_eq!(Rgba::hex(0x123456).rgba8(), [0x12, 0x34, 0x56, 0xFF]);
    }

    #[test]
    fn sender_and_status_roles_are_distinct() {
        let colors = GEIST_BLACK.colors;
        assert_ne!(colors.background, colors.surface);
        assert_ne!(colors.text, colors.text_secondary);
        assert_ne!(colors.success, colors.warning);
        assert_ne!(colors.warning, colors.danger);
        assert_eq!(colors.text.alpha, 0xFF);
    }

    #[test]
    fn touch_controls_meet_the_android_minimum() {
        // Token tables are constants, so these invariants are checked at
        // compile time; the test keeps them visible in the suite inventory.
        const {
            assert!(GEIST_BLACK.metrics.control_touch >= 44);
            assert!(GEIST_BLACK.metrics.control_regular < GEIST_BLACK.metrics.control_touch);
            assert!(GEIST_BLACK.metrics.font_regular > GEIST_BLACK.metrics.font_small);
        }
    }
}
