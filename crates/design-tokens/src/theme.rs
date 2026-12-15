//! Semantic theme registry shared by both renderers.
//!
//! Silvestris owns pixel values on the desktop and the Makepad script owns them
//! on Android. This module is the product-level contract that both consume:
//! four themes, two families, two appearances, one stable persisted slug, and
//! one first-run default per platform. It deliberately does not try to make the
//! two renderers produce identical glyph metrics.

use super::geist::Colors;
use super::geist::Metrics;
use super::geist::Rgba;
use super::geist::Theme;
use super::geist::GEIST_BLACK;

/// The renderer a theme is chosen for.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Platform {
    /// GPUI + Silvestris desktop.
    Desktop,
    /// Makepad mobile.
    Mobile,
}

/// Light or dark appearance.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Appearance {
    /// Light surface with dark text.
    Light,
    /// Dark surface with light text.
    Dark,
}

/// Visual family.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ThemeFamily {
    /// Aqua desktop family.
    Aqua,
    /// Geist family, shared by desktop and mobile.
    Geist,
}

/// One of the four supported themes.
///
/// The identity is the family/appearance pair, not the persisted slug and not a
/// renderer-specific theme handle. Both renderers map this value to their own
/// palette without changing application state.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ThemeId {
    family: ThemeFamily,
    appearance: Appearance,
}

impl ThemeId {
    /// Aqua Light, the desktop first-run default.
    pub const AQUA_LIGHT: Self = Self::new(ThemeFamily::Aqua, Appearance::Light);
    /// Aqua Dark.
    pub const AQUA_DARK: Self = Self::new(ThemeFamily::Aqua, Appearance::Dark);
    /// Geist Light.
    pub const GEIST_LIGHT: Self = Self::new(ThemeFamily::Geist, Appearance::Light);
    /// Geist Black, the Android first-run default.
    pub const GEIST_BLACK: Self = Self::new(ThemeFamily::Geist, Appearance::Dark);

    /// Every theme this build knows, in stable order.
    pub const ALL: [Self; 4] = [
        Self::AQUA_LIGHT,
        Self::AQUA_DARK,
        Self::GEIST_LIGHT,
        Self::GEIST_BLACK,
    ];

    /// Builds a theme identity.
    #[must_use]
    pub const fn new(family: ThemeFamily, appearance: Appearance) -> Self {
        Self { family, appearance }
    }

    /// Visual family.
    #[must_use]
    pub const fn family(self) -> ThemeFamily {
        self.family
    }

    /// Light or dark appearance.
    #[must_use]
    pub const fn appearance(self) -> Appearance {
        self.appearance
    }

    /// Stable persisted slug, independent of the display label.
    #[must_use]
    pub const fn slug(self) -> &'static str {
        match (self.family, self.appearance) {
            (ThemeFamily::Aqua, Appearance::Light) => "aqua-light",
            (ThemeFamily::Aqua, Appearance::Dark) => "aqua-dark",
            (ThemeFamily::Geist, Appearance::Light) => "geist-light",
            (ThemeFamily::Geist, Appearance::Dark) => "geist-black",
        }
    }

    /// Human-readable label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match (self.family, self.appearance) {
            (ThemeFamily::Aqua, Appearance::Light) => "Aqua Light",
            (ThemeFamily::Aqua, Appearance::Dark) => "Aqua Dark",
            (ThemeFamily::Geist, Appearance::Light) => "Geist Light",
            (ThemeFamily::Geist, Appearance::Dark) => "Geist Black",
        }
    }
}

/// Parses a persisted slug, rejecting anything this build does not know.
///
/// An unknown slug is a first-run condition, not a reason to guess a theme by
/// prefix: silently coercing `aqua-midnight` to Aqua Light would hide a bad
/// migration or a downgrade from a newer build.
#[must_use]
pub fn from_slug(value: &str) -> Option<ThemeId> {
    ThemeId::ALL.into_iter().find(|id| id.slug() == value)
}

/// First-run theme for a platform.
///
/// Desktop starts in Aqua Light; mobile starts in Geist Black. A user choice
/// always overrides this value and is persisted by the renderer.
#[must_use]
pub const fn default_for(platform: Platform) -> ThemeId {
    match platform {
        Platform::Desktop => ThemeId::AQUA_LIGHT,
        Platform::Mobile => ThemeId::GEIST_BLACK,
    }
}

const AQUA_LIGHT: Theme = Theme {
    name: "Aqua Light",
    colors: Colors {
        background: Rgba::hex(0xF7F9FC),
        surface: Rgba::hex(0xFFFFFF),
        raised: Rgba::hex(0xEDF2F9),
        text: Rgba::hex(0x10243A),
        text_secondary: Rgba::hex(0x3A5068),
        text_muted: Rgba::hex(0x6B7F96),
        accent: Rgba::hex(0x0A6CD4),
        focus: Rgba::hex(0x2F80ED),
        success: Rgba::hex(0x1B7F5A),
        warning: Rgba::hex(0xA85B00),
        danger: Rgba::hex(0xC0392B),
        border: Rgba::hex(0xD6E0EC),
        selection: Rgba::hex(0xD8E8FF),
    },
    metrics: GEIST_BLACK.metrics,
};

const AQUA_DARK: Theme = Theme {
    name: "Aqua Dark",
    colors: Colors {
        background: Rgba::hex(0x0E1724),
        surface: Rgba::hex(0x152235),
        raised: Rgba::hex(0x1D2E45),
        text: Rgba::hex(0xEAF2FB),
        text_secondary: Rgba::hex(0xC4D4E6),
        text_muted: Rgba::hex(0x8FA6BF),
        accent: Rgba::hex(0x63A4FF),
        focus: Rgba::hex(0x8AB4F8),
        success: Rgba::hex(0x62C793),
        warning: Rgba::hex(0xF0A24B),
        danger: Rgba::hex(0xF07171),
        border: Rgba::hex(0x2C4058),
        selection: Rgba::hex(0x27405F),
    },
    metrics: GEIST_BLACK.metrics,
};

const GEIST_LIGHT: Theme = Theme {
    name: "Geist Light",
    colors: Colors {
        background: Rgba::hex(0xFAFAFA),
        surface: Rgba::hex(0xFFFFFF),
        raised: Rgba::hex(0xF0F0F2),
        text: Rgba::hex(0x111113),
        text_secondary: Rgba::hex(0x3D3D40),
        text_muted: Rgba::hex(0x707076),
        accent: Rgba::hex(0x0070F3),
        focus: Rgba::hex(0x3291FF),
        success: Rgba::hex(0x1A7F5A),
        warning: Rgba::hex(0xF5A623),
        danger: Rgba::hex(0xE00E0E),
        border: Rgba::hex(0xE5E5E8),
        selection: Rgba::hex(0xDCEBFF),
    },
    metrics: GEIST_BLACK.metrics,
};

/// Semantic roles for one theme.
#[must_use]
pub const fn theme(id: ThemeId) -> &'static Theme {
    match id {
        ThemeId::AQUA_LIGHT => &AQUA_LIGHT,
        ThemeId::AQUA_DARK => &AQUA_DARK,
        ThemeId::GEIST_LIGHT => &GEIST_LIGHT,
        ThemeId::GEIST_BLACK => &GEIST_BLACK,
    }
}

/// Spacing and touch metrics, shared by every theme.
#[must_use]
pub const fn metrics() -> Metrics {
    GEIST_BLACK.metrics
}

#[cfg(test)]
mod tests {
    use super::from_slug;
    use super::metrics;
    use super::theme;
    use super::Appearance;
    use super::Platform;
    use super::ThemeId;

    #[test]
    fn every_theme_roundtrips_through_its_slug() {
        for id in ThemeId::ALL {
            assert_eq!(
                from_slug(id.slug()),
                Some(id),
                "{} must survive persistence",
                id.label()
            );
            assert_eq!(theme(id).name, id.label());
        }
    }

    #[test]
    fn slugs_are_distinct_and_unknown_slugs_are_rejected() {
        let mut slugs: Vec<&str> = ThemeId::ALL.iter().map(|id| id.slug()).collect();
        slugs.sort_unstable();
        slugs.dedup();
        assert_eq!(slugs.len(), ThemeId::ALL.len());
        assert_eq!(from_slug(""), None);
        assert_eq!(from_slug("aqua-midnight"), None);
        assert_eq!(from_slug("AQUA-LIGHT"), None);
    }

    #[test]
    fn first_run_defaults_are_platform_specific() {
        assert_eq!(super::default_for(Platform::Desktop), ThemeId::AQUA_LIGHT);
        assert_eq!(super::default_for(Platform::Mobile), ThemeId::GEIST_BLACK);
        assert_eq!(ThemeId::AQUA_LIGHT.appearance(), Appearance::Light);
        assert_eq!(ThemeId::GEIST_BLACK.appearance(), Appearance::Dark);
    }

    #[test]
    fn every_family_has_a_light_and_dark_variant() {
        for family in [super::ThemeFamily::Aqua, super::ThemeFamily::Geist] {
            assert!(ThemeId::ALL
                .iter()
                .any(|id| id.family() == family && id.appearance() == Appearance::Light));
            assert!(ThemeId::ALL
                .iter()
                .any(|id| id.family() == family && id.appearance() == Appearance::Dark));
        }
    }

    #[test]
    fn roles_stay_distinct_in_every_theme() {
        for id in ThemeId::ALL {
            let roles = theme(id).colors;
            assert_ne!(roles.background, roles.surface, "{} surface", id.label());
            assert_ne!(roles.text, roles.background, "{} text", id.label());
            assert_ne!(roles.success, roles.danger, "{} status", id.label());
            assert_ne!(roles.accent, roles.border, "{} accent", id.label());
            assert_eq!(roles.text.alpha, 0xFF, "{} text opacity", id.label());
        }
        assert!(metrics().control_touch >= 44);
    }
}
