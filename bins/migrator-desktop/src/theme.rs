//! Polished enterprise Light/Dark theme palette and visual helpers for `egui`.

use egui::{self, Color32, CornerRadius, Margin, Stroke};

#[derive(Debug, Clone, Copy)]
pub struct ThemePalette {
    pub dark: bool,
    pub brand: Color32,
    pub brand_soft: Color32,
    pub emerald: Color32,
    pub emerald_soft: Color32,
    pub amber: Color32,
    pub amber_soft: Color32,
    pub danger: Color32,
    pub danger_soft: Color32,
    pub surface: Color32,
    pub subtle: Color32,
    pub border: Color32,
    pub text_main: Color32,
    pub text_muted: Color32,
    pub console_bg: Color32,
    pub console_fg: Color32,
}

impl ThemePalette {
    pub fn light() -> Self {
        Self {
            dark: false,
            brand: Color32::from_rgb(37, 99, 235),
            brand_soft: Color32::from_rgb(239, 246, 255),
            emerald: Color32::from_rgb(5, 150, 105),
            emerald_soft: Color32::from_rgb(236, 253, 245),
            amber: Color32::from_rgb(217, 119, 6),
            amber_soft: Color32::from_rgb(255, 251, 235),
            danger: Color32::from_rgb(220, 38, 38),
            danger_soft: Color32::from_rgb(254, 242, 242),
            surface: Color32::from_rgb(255, 255, 255),
            subtle: Color32::from_rgb(248, 250, 252),
            border: Color32::from_rgb(203, 213, 225),
            text_main: Color32::from_rgb(15, 23, 42),
            text_muted: Color32::from_rgb(100, 116, 139),
            console_bg: Color32::from_rgb(11, 17, 32),
            console_fg: Color32::from_rgb(226, 232, 240),
        }
    }

    pub fn dark() -> Self {
        Self {
            dark: true,
            brand: Color32::from_rgb(59, 130, 246),
            brand_soft: Color32::from_rgb(30, 58, 138),
            emerald: Color32::from_rgb(16, 185, 129),
            emerald_soft: Color32::from_rgb(6, 78, 59),
            amber: Color32::from_rgb(245, 158, 11),
            amber_soft: Color32::from_rgb(120, 53, 15),
            danger: Color32::from_rgb(239, 68, 68),
            danger_soft: Color32::from_rgb(127, 29, 29),
            surface: Color32::from_rgb(30, 41, 59),
            subtle: Color32::from_rgb(15, 23, 42),
            border: Color32::from_rgb(51, 65, 85),
            text_main: Color32::from_rgb(241, 245, 249),
            text_muted: Color32::from_rgb(148, 163, 184),
            console_bg: Color32::from_rgb(2, 6, 23),
            console_fg: Color32::from_rgb(226, 232, 240),
        }
    }

    pub fn apply(&self, ctx: &egui::Context) {
        let mut visuals = if self.dark {
            egui::Visuals::dark()
        } else {
            egui::Visuals::light()
        };
        visuals.window_fill = self.surface;
        visuals.panel_fill = self.subtle;
        visuals.faint_bg_color = self.subtle;
        visuals.extreme_bg_color = if self.dark {
            Color32::from_rgb(15, 23, 42)
        } else {
            Color32::from_rgb(255, 255, 255)
        };
        visuals.selection.bg_fill = self.brand;
        visuals.selection.stroke = Stroke::new(1.0_f32, Color32::WHITE);
        visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0_f32, self.border);
        visuals.widgets.inactive.corner_radius = CornerRadius::same(5);
        visuals.widgets.hovered.corner_radius = CornerRadius::same(5);
        visuals.widgets.active.corner_radius = CornerRadius::same(5);
        visuals.window_corner_radius = CornerRadius::same(8);

        let mut style = (*ctx.global_style()).clone();
        style.visuals = visuals;
        style.spacing.item_spacing = egui::vec2(8.0, 6.0);
        style.spacing.button_padding = egui::vec2(10.0, 5.0);
        style.spacing.window_margin = Margin::same(12);
        ctx.set_global_style(style);
    }

    pub fn card_frame(&self) -> egui::Frame {
        egui::Frame::new()
            .fill(self.surface)
            .stroke(Stroke::new(1.0_f32, self.border))
            .corner_radius(CornerRadius::same(8))
            .inner_margin(Margin::same(10))
    }

    pub fn pill_badge(&self, ui: &mut egui::Ui, text: &str, bg: Color32, fg: Color32) {
        egui::Frame::new()
            .fill(bg)
            .corner_radius(CornerRadius::same(4))
            .inner_margin(Margin::symmetric(6, 2))
            .show(ui, |ui| {
                ui.label(egui::RichText::new(text).size(11.0).strong().color(fg));
            });
    }
}

pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = 1024.0 * 1024.0;
    const GB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.2} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}
