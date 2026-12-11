//! Cross-platform OS CJK font loader for crisp Chinese/UTF-8 rendering in `egui`
//! without bloating the standalone binary or requiring internet access.

use eframe::egui;
use std::path::{Path, PathBuf};

/// Configure `egui` font definitions by prepending the best available native OS CJK font
/// as primary proportional fallback and monospace fallback.
pub fn configure_cjk_fonts(ctx: &egui::Context) -> Option<PathBuf> {
    let mut fonts = egui::FontDefinitions::default();
    let loaded = find_and_read_os_cjk_font();

    if let Some((path, bytes)) = loaded {
        let key = "os_cjk_font".to_owned();
        fonts
            .font_data
            .insert(key.clone(), egui::FontData::from_owned(bytes).into());

        // Insert CJK font right after default Latin proportional font (or first for uniform CJK look)
        if let Some(prop) = fonts.families.get_mut(&egui::FontFamily::Proportional) {
            prop.insert(0, key.clone());
        }
        // Keep Hack monospace first for ASCII/SQL alignment, CJK right behind for Chinese comments/logs
        if let Some(mono) = fonts.families.get_mut(&egui::FontFamily::Monospace) {
            mono.push(key);
        }

        ctx.set_fonts(fonts);
        tracing::info!("Loaded native OS CJK font: {}", path.display());
        return Some(path);
    }

    tracing::warn!("No OS CJK font found; Chinese glyphs may render as fallback boxes.");
    ctx.set_fonts(fonts);
    None
}

pub fn find_and_read_os_cjk_font() -> Option<(PathBuf, Vec<u8>)> {
    for candidate in platform_cjk_candidates() {
        if candidate.is_file() {
            if let Ok(bytes) = std::fs::read(&candidate) {
                if bytes.len() > 64 * 1024 {
                    return Some((candidate, bytes));
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    if let Some(found) = scan_linux_font_dirs() {
        if let Ok(bytes) = std::fs::read(&found) {
            if bytes.len() > 64 * 1024 {
                return Some((found, bytes));
            }
        }
    }

    None
}

fn platform_cjk_candidates() -> Vec<PathBuf> {
    #[cfg(target_os = "windows")]
    {
        let windir = std::env::var("WINDIR").unwrap_or_else(|_| "C:\\Windows".to_string());
        let fonts = PathBuf::from(windir).join("Fonts");
        vec![
            fonts.join("msyh.ttc"), // Microsoft YaHei (Win10/11/Server standard)
            fonts.join("msyh.ttf"),
            fonts.join("Deng.ttf"),   // DengXian
            fonts.join("simhei.ttf"), // SimHei
            fonts.join("simsun.ttc"), // SimSun
            fonts.join("msjh.ttc"),   // Microsoft JhengHei
            fonts.join("mingliub.ttc"),
            fonts.join("YuGothR.ttc"),
            fonts.join("malgun.ttf"),
        ]
    }

    #[cfg(target_os = "macos")]
    {
        vec![
            PathBuf::from("/System/Library/Fonts/PingFang.ttc"),
            PathBuf::from("/System/Library/Fonts/Hiragino Sans GB.ttc"),
            PathBuf::from("/System/Library/Fonts/STHeiti Medium.ttc"),
            PathBuf::from("/System/Library/Fonts/STHeiti Light.ttc"),
            PathBuf::from("/System/Library/Fonts/Supplemental/Songti.ttc"),
            PathBuf::from("/Library/Fonts/Arial Unicode.ttf"),
        ]
    }

    #[cfg(target_os = "linux")]
    {
        vec![
            PathBuf::from("/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc"),
            PathBuf::from("/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc"),
            PathBuf::from("/usr/share/fonts/google-noto-cjk/NotoSansCJK-Regular.ttc"),
            PathBuf::from("/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc"),
            PathBuf::from("/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc"),
            PathBuf::from("/usr/share/fonts/truetype/wqy/wqy-microhei.ttc"),
            PathBuf::from("/usr/share/fonts/wqy-zenhei/wqy-zenhei.ttc"),
            PathBuf::from("/usr/share/fonts/truetype/droid/DroidSansFallbackFull.ttf"),
        ]
    }

    #[cfg(not(any(target_os = "windows", target_os = "macos", target_os = "linux")))]
    {
        Vec::new()
    }
}

#[cfg(target_os = "linux")]
fn scan_linux_font_dirs() -> Option<PathBuf> {
    let mut roots = vec![
        PathBuf::from("/usr/share/fonts"),
        PathBuf::from("/usr/local/share/fonts"),
    ];
    if let Ok(home) = std::env::var("HOME") {
        roots.push(PathBuf::from(home).join(".local/share/fonts"));
    }
    let keywords = [
        "cjk",
        "notosanssc",
        "sourcehan",
        "wqy",
        "zenhei",
        "yahei",
        "simhei",
    ];
    for root in roots {
        if let Some(found) = walk_for_font(&root, &keywords, 0) {
            return Some(found);
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn walk_for_font(dir: &Path, keywords: &[&str], depth: usize) -> Option<PathBuf> {
    if depth > 4 || !dir.is_dir() {
        return None;
    }
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            if let Some(found) = walk_for_font(&p, keywords, depth + 1) {
                return Some(found);
            }
        } else if let Some(name) = p.file_name().and_then(|n| n.to_str()) {
            let lower = name.to_lowercase();
            let valid_ext =
                lower.ends_with(".ttc") || lower.ends_with(".ttf") || lower.ends_with(".otf");
            if valid_ext && keywords.iter().any(|k| lower.contains(k)) {
                return Some(p);
            }
        }
    }
    None
}

#[allow(dead_code)]
fn _keep_path_import(_: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cjk_font_candidates_non_empty() {
        assert!(!platform_cjk_candidates().is_empty());
    }

    #[cfg(any(target_os = "macos", target_os = "windows"))]
    #[test]
    fn test_os_cjk_font_detected_on_desktop_os() {
        let loaded = find_and_read_os_cjk_font();
        assert!(
            loaded.is_some(),
            "Expected a native OS CJK font on macOS/Windows"
        );
        let (path, bytes) = loaded.unwrap();
        assert!(bytes.len() > 64 * 1024, "Font {} too small", path.display());
    }
}
