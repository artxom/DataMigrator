//! Top global bar, Left resource explorer (Connections + Schema/Table Browser),
//! and Tab 1: Task Configuration, Column Mapping & Masking, Smart Sharding, and Tuning.

use crate::state::{DesktopApp, PendingConfirm, ToastKind, WorkspaceTab};
use crate::theme::ThemePalette;
use connector_local_file::validate_local_dir;
use egui::{self, Color32, RichText};
use egui_extras::{Column, TableBuilder};
use migrator_model::{ConversionSeverity, EnvTag, JobMode};

const TRANSFORM_CHOICES: &[(&str, &str)] = &[
    ("NONE", "无"),
    ("MASK_PHONE", "手机号掩码"),
    ("MASK_ID_CARD", "身份证掩码"),
    ("MASK_BANK_CARD", "银行卡掩码"),
    ("MASK_NAME", "姓名脱敏"),
    ("SHA256_HASH", "SHA-256 哈希"),
    ("STRIP_NUL", "清洗 0x00"),
];

pub fn render_topbar(
    app: &mut DesktopApp,
    ui: &mut egui::Ui,
    ctx: &egui::Context,
    p: &ThemePalette,
) {
    egui::Panel::top("global_topbar")
        .exact_size(46.0)
        .frame(
            egui::Frame::new()
                .fill(p.surface)
                .stroke(egui::Stroke::new(1.0_f32, p.border))
                .inner_margin(egui::Margin::symmetric(12, 6)),
        )
        .show_inside(ui, |ui| {
            ui.horizontal_centered(|ui| {
                // Brand + Pure Rust Native Badge
                p.pill_badge(ui, "⇄", p.brand, Color32::WHITE);
                ui.label(
                    RichText::new("Hetero DB Migrator")
                        .size(15.0)
                        .strong()
                        .color(p.text_main),
                );
                p.pill_badge(
                    ui,
                    &format!("Pure Rust CPU · {} 核", app.cpu_count),
                    p.brand_soft,
                    p.brand,
                );

                ui.add_space(12.0);

                // Compact live telemetry strip
                egui::Frame::new()
                    .fill(p.subtle)
                    .stroke(egui::Stroke::new(1.0_f32, p.border))
                    .corner_radius(egui::CornerRadius::same(16))
                    .inner_margin(egui::Margin::symmetric(10, 4))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            let dot_color = if app.telemetry.is_running {
                                p.emerald
                            } else {
                                p.text_muted
                            };
                            ui.label(RichText::new("●").color(dot_color).size(11.0));
                            let phase = if app.telemetry.status_text.is_empty() {
                                "就绪"
                            } else {
                                &app.telemetry.status_text
                            };
                            ui.label(RichText::new(phase).size(12.0).strong());
                            ui.separator();
                            ui.monospace(format!(
                                "{}/{}",
                                app.telemetry.completed, app.telemetry.total
                            ));
                            ui.separator();
                            ui.monospace(format!("{} 行", app.telemetry.rows_total));
                            ui.separator();
                            let mbps = if app.telemetry.elapsed_sec > 0.05 {
                                app.telemetry.bytes_total as f64
                                    / (1024.0 * 1024.0)
                                    / app.telemetry.elapsed_sec
                            } else {
                                0.0
                            };
                            ui.label(
                                RichText::new(format!("{mbps:.2} MB/s"))
                                    .monospace()
                                    .strong()
                                    .color(p.brand),
                            );
                            if app.telemetry.is_running {
                                ui.separator();
                                if ui
                                    .add(
                                        egui::Button::new(
                                            RichText::new("暂停").color(Color32::WHITE).size(11.0),
                                        )
                                        .fill(p.amber),
                                    )
                                    .clicked()
                                {
                                    app.orchestrator.request_safe_stop();
                                }
                                if ui
                                    .add(
                                        egui::Button::new(
                                            RichText::new("中止").color(Color32::WHITE).size(11.0),
                                        )
                                        .fill(p.danger),
                                    )
                                    .clicked()
                                {
                                    app.orchestrator.request_force_abort();
                                }
                            }
                        });
                    });

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let theme_label = if app.dark_mode {
                        "☀ 亮色"
                    } else {
                        "🌙 暗色"
                    };
                    if ui.button(theme_label).clicked() {
                        app.dark_mode = !app.dark_mode;
                        app.palette().apply(ctx);
                    }
                    if ui
                        .add(
                            egui::Button::new(
                                RichText::new("+ 新建连接").color(Color32::WHITE).strong(),
                            )
                            .fill(p.brand),
                        )
                        .clicked()
                    {
                        app.open_conn_modal(None);
                    }
                    if ui.button("双端容量评估").clicked() {
                        app.spawn_probe_pair(ctx);
                    }
                });
            });
        });
}

pub fn render_left_sidebar(
    app: &mut DesktopApp,
    ui: &mut egui::Ui,
    ctx: &egui::Context,
    p: &ThemePalette,
) {
    egui::Panel::left("resource_explorer")
        .resizable(true)
        .default_size(290.0)
        .min_size(240.0)
        .max_size(440.0)
        .frame(
            egui::Frame::new()
                .fill(p.surface)
                .stroke(egui::Stroke::new(1.0_f32, p.border))
                .inner_margin(egui::Margin::same(10)),
        )
        .show_inside(ui, |ui| {
            // Section 1: Saved Connections
            ui.horizontal(|ui| {
                ui.label(RichText::new("数据库连接").strong().size(13.5));
                p.pill_badge(
                    ui,
                    &app.connections.len().to_string(),
                    p.brand_soft,
                    p.brand,
                );
            });
            ui.add_space(4.0);

            let mut edit_target = None;
            let mut delete_target = None;
            let mut browse_target = None;

            egui::ScrollArea::vertical()
                .id_salt("conn_list_scroll")
                .max_height(210.0)
                .show(ui, |ui| {
                    if app.connections.is_empty() {
                        ui.label(
                            RichText::new("暂无连接，点击右上角「+ 新建连接」添加。")
                                .color(p.text_muted)
                                .size(12.0),
                        );
                    }
                    for c in &app.connections {
                        let is_selected = app.explorer_conn_id == c.id;
                        egui::Frame::new()
                            .fill(if is_selected { p.brand_soft } else { p.subtle })
                            .stroke(egui::Stroke::new(
                                1.0_f32,
                                if is_selected { p.brand } else { p.border },
                            ))
                            .corner_radius(egui::CornerRadius::same(6))
                            .inner_margin(egui::Margin::same(7))
                            .show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    let (env_bg, env_fg) = match c.env_tag {
                                        EnvTag::Prod => (p.danger_soft, p.danger),
                                        EnvTag::Uat => (p.amber_soft, p.amber),
                                        EnvTag::Dev => (p.emerald_soft, p.emerald),
                                    };
                                    p.pill_badge(ui, c.env_tag.as_str(), env_bg, env_fg);
                                    p.pill_badge(ui, c.db_type.as_str(), p.surface, p.text_main);
                                    if c.readonly_lock {
                                        p.pill_badge(ui, "只读", p.danger_soft, p.danger);
                                    }
                                });
                                ui.add_space(2.0);
                                ui.label(RichText::new(&c.name).strong().size(12.5));
                                ui.label(
                                    RichText::new(format!("{}:{}/{}", c.host, c.port, c.dbname))
                                        .monospace()
                                        .size(11.0)
                                        .color(p.text_muted),
                                );
                                ui.horizontal(|ui| {
                                    if ui.small_button("浏览").clicked() {
                                        browse_target = Some(c.id.clone());
                                    }
                                    if ui.small_button("编辑").clicked() {
                                        edit_target = Some(c.clone());
                                    }
                                    if ui
                                        .small_button(RichText::new("删除").color(p.danger))
                                        .clicked()
                                    {
                                        delete_target = Some((c.id.clone(), c.name.clone()));
                                    }
                                });
                            });
                        ui.add_space(4.0);
                    }
                });

            if let Some(id) = browse_target {
                app.explorer_conn_id = id;
                app.spawn_load_explorer_schemas(ctx);
            }
            if let Some(c) = edit_target {
                app.open_conn_modal(Some(&c));
            }
            if let Some((id, name)) = delete_target {
                app.pending_confirm = Some(PendingConfirm::DeleteConnection { id, name });
            }

            ui.add_space(6.0);
            ui.separator();
            ui.add_space(4.0);

            // Section 2: Schema & Table Explorer
            ui.horizontal(|ui| {
                ui.label(RichText::new("库表浏览").strong().size(13.5));
                if let Some(ms) = app.explorer_last_ms {
                    ui.label(
                        RichText::new(format!("{} 表 · {:.0}ms", app.explorer_tables.len(), ms))
                            .size(11.0)
                            .color(p.text_muted),
                    );
                }
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui
                        .add_enabled(!app.explorer_loading, egui::Button::new("↻ 刷新"))
                        .clicked()
                    {
                        app.spawn_load_explorer_tables(ctx);
                    }
                });
            });

            // Connection selector
            let prev_exp_conn = app.explorer_conn_id.clone();
            let cur_exp_name = app
                .conn_by_id(&app.explorer_conn_id)
                .map(|c| c.name.as_str())
                .unwrap_or("选择连接...");
            egui::ComboBox::from_id_salt("exp_conn_combo")
                .width(ui.available_width())
                .selected_text(cur_exp_name)
                .show_ui(ui, |ui| {
                    for c in &app.connections {
                        ui.selectable_value(
                            &mut app.explorer_conn_id,
                            c.id.clone(),
                            format!("[{}] {}", c.db_type.as_str(), c.name),
                        );
                    }
                });
            if app.explorer_conn_id != prev_exp_conn {
                app.spawn_load_explorer_schemas(ctx);
            }

            // Schema selector
            let prev_schema = app.explorer_schema.clone();
            egui::ComboBox::from_id_salt("exp_schema_combo")
                .width(ui.available_width())
                .selected_text(&app.explorer_schema)
                .show_ui(ui, |ui| {
                    for s in &app.explorer_schemas {
                        ui.selectable_value(&mut app.explorer_schema, s.clone(), s);
                    }
                });
            if app.explorer_schema != prev_schema {
                app.spawn_load_explorer_tables(ctx);
            }

            ui.add(
                egui::TextEdit::singleline(&mut app.explorer_search)
                    .hint_text("过滤表名...")
                    .desired_width(f32::INFINITY),
            );
            ui.add_space(4.0);

            if app.explorer_loading {
                ui.horizontal(|ui| {
                    ui.spinner();
                    ui.label("正在极速读取表清单...");
                });
            }

            let filter_lower = app.explorer_search.trim().to_lowercase();
            let filtered: Vec<migrator_model::TableSummary> = app
                .explorer_tables
                .iter()
                .filter(|t| {
                    filter_lower.is_empty() || t.table_name.to_lowercase().contains(&filter_lower)
                })
                .cloned()
                .collect();

            let mut set_src: Option<String> = None;
            let mut set_tgt: Option<String> = None;

            egui::ScrollArea::vertical()
                .id_salt("exp_table_scroll")
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    if filtered.is_empty() && !app.explorer_loading {
                        ui.label(
                            RichText::new("点击「浏览」或「↻ 刷新」加载库表。")
                                .color(p.text_muted)
                                .size(12.0),
                        );
                    }
                    for t in &filtered {
                        egui::Frame::new()
                            .fill(p.subtle)
                            .stroke(egui::Stroke::new(1.0_f32, p.border))
                            .corner_radius(egui::CornerRadius::same(5))
                            .inner_margin(egui::Margin::symmetric(7, 5))
                            .show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    ui.label(RichText::new(&t.table_name).strong().size(12.0));
                                    ui.with_layout(
                                        egui::Layout::right_to_left(egui::Align::Center),
                                        |ui| {
                                            if ui
                                                .small_button("目")
                                                .on_hover_text("设为目标表")
                                                .clicked()
                                            {
                                                set_tgt = Some(t.table_name.clone());
                                            }
                                            if ui
                                                .small_button("源")
                                                .on_hover_text("设为源表")
                                                .clicked()
                                            {
                                                set_src = Some(t.table_name.clone());
                                            }
                                        },
                                    );
                                });
                                ui.label(
                                    RichText::new(format!(
                                        "≈ {} 行 · {} · {} 索引",
                                        t.est_rows, t.total_size, t.index_count
                                    ))
                                    .size(10.5)
                                    .color(p.text_muted),
                                );
                            });
                        ui.add_space(3.0);
                    }
                });

            if let Some(tbl) = set_src {
                app.src_conn_id = app.explorer_conn_id.clone();
                app.src_schema = app.explorer_schema.clone();
                app.src_table = tbl.clone();
                if app.tgt_table.trim().is_empty() {
                    app.tgt_table = tbl.clone();
                }
                app.active_tab = WorkspaceTab::Workbench;
                app.push_toast(ToastKind::Info, format!("已设为源表: {tbl}"));
            }
            if let Some(tbl) = set_tgt {
                app.tgt_conn_id = app.explorer_conn_id.clone();
                app.tgt_schema = app.explorer_schema.clone();
                app.tgt_table = tbl.clone();
                app.active_tab = WorkspaceTab::Workbench;
                app.push_toast(ToastKind::Info, format!("已设为目标表: {tbl}"));
            }
        });
}

pub fn render_tab_workbench(
    app: &mut DesktopApp,
    ui: &mut egui::Ui,
    ctx: &egui::Context,
    p: &ThemePalette,
) {
    // Card 1: Job Mode & Source/Target Endpoints
    p.card_frame().show(ui, |ui| {
        ui.horizontal_wrapped(|ui| {
            ui.label(RichText::new("作业模式:").strong());
            ui.selectable_value(&mut app.job_mode, JobMode::DbSync, "异构同步 (DB ⇄ DB)");
            ui.selectable_value(&mut app.job_mode, JobMode::LocalBackup, "导出本地归档");
            ui.selectable_value(&mut app.job_mode, JobMode::LocalRestore, "本地归档还原");

            if app.job_mode != JobMode::LocalBackup {
                ui.add_space(16.0);
                ui.label(RichText::new("目标表策略:").strong());
                egui::ComboBox::from_id_salt("target_pre_action_combo")
                    .selected_text(match app.tuning.target_pre_action.as_str() {
                        "TRUNCATE" => "写入前清空 (TRUNCATE)",
                        "DROP_CREATE" => "删除并重建 (DROP & CREATE)",
                        _ => "追加写入 (不存在自动建表)",
                    })
                    .show_ui(ui, |ui| {
                        ui.selectable_value(
                            &mut app.tuning.target_pre_action,
                            "APPEND".to_string(),
                            "追加写入 (不存在自动建表)",
                        );
                        ui.selectable_value(
                            &mut app.tuning.target_pre_action,
                            "TRUNCATE".to_string(),
                            "写入前清空 (TRUNCATE)",
                        );
                        ui.selectable_value(
                            &mut app.tuning.target_pre_action,
                            "DROP_CREATE".to_string(),
                            "删除并重建 (DROP & CREATE)",
                        );
                    });
            }
        });

        ui.add_space(6.0);
        ui.separator();
        ui.add_space(6.0);

        ui.columns(2, |cols| {
            // Left column: Source DB (or Local Archive for Restore)
            if app.job_mode == JobMode::LocalRestore {
                render_local_dir_box(app, &mut cols[0], p, "归档源目录 (读取 .csv/.gz/.zst)");
            } else {
                render_endpoint_box(app, &mut cols[0], p, true);
            }

            // Right column: Target DB (or Local Archive for Backup)
            if app.job_mode == JobMode::LocalBackup {
                render_local_dir_box(app, &mut cols[1], p, "本地导出目录 (原子 .part 落盘)");
            } else {
                render_endpoint_box(app, &mut cols[1], p, false);
            }
        });

        if app.job_mode == JobMode::DbSync {
            ui.add_space(4.0);
            if ui.small_button("⇄ 互换源端与目标端").clicked() {
                std::mem::swap(&mut app.src_conn_id, &mut app.tgt_conn_id);
                std::mem::swap(&mut app.src_schema, &mut app.tgt_schema);
                std::mem::swap(&mut app.src_table, &mut app.tgt_table);
            }
        }
    });

    ui.add_space(8.0);

    // Middle Row: Column Mapping (Left) + Sharding & Tuning (Right)
    ui.columns(2, |cols| {
        // Left: Visual Column Mapping & Desensitization
        p.card_frame().show(&mut cols[0], |ui| {
            ui.horizontal_wrapped(|ui| {
                ui.label(RichText::new("字段映射与脱敏").strong().size(13.5));
                ui.label(
                    RichText::new(&app.mapping_summary)
                        .size(11.5)
                        .color(p.text_muted),
                );
            });
            ui.horizontal_wrapped(|ui| {
                if ui
                    .add_enabled(!app.mapping_loading, egui::Button::new("加载字段"))
                    .clicked()
                {
                    app.spawn_load_column_mapping(ctx);
                }
                if ui.button("全选").clicked() {
                    for r in &mut app.mapping_rows {
                        r.enabled = true;
                    }
                }
                if ui.button("仅匹配").clicked() {
                    for r in &mut app.mapping_rows {
                        r.enabled = r.status.contains("匹配") || r.status.contains("新建");
                    }
                }
                if ui.button("预览 DDL").clicked() {
                    app.sql_preview = crate::state::SqlPreviewModal {
                        open: true,
                        title: "目标建表 DDL 预览".to_string(),
                        meta: app.mapping_summary.clone(),
                        content: if app.ddl_preview.is_empty() {
                            "-- 请先点击「加载字段」生成跨库建表 DDL".to_string()
                        } else {
                            app.ddl_preview.clone()
                        },
                    };
                }
                if app.mapping_loading {
                    ui.spinner();
                }
            });

            ui.add_space(4.0);
            TableBuilder::new(ui)
                .id_salt("mapping_table")
                .striped(true)
                .resizable(true)
                .min_scrolled_height(310.0)
                .max_scroll_height(360.0)
                .column(Column::exact(36.0))
                .column(Column::initial(105.0).at_least(70.0))
                .column(Column::initial(95.0).at_least(70.0))
                .column(Column::initial(105.0).at_least(70.0))
                .column(Column::initial(100.0).at_least(75.0))
                .column(Column::remainder().at_least(75.0))
                .header(22.0, |mut h| {
                    h.col(|ui| {
                        ui.strong("同步");
                    });
                    h.col(|ui| {
                        ui.strong("源列名");
                    });
                    h.col(|ui| {
                        ui.strong("源类型");
                    });
                    h.col(|ui| {
                        ui.strong("目标列名");
                    });
                    h.col(|ui| {
                        ui.strong("脱敏/清洗");
                    });
                    h.col(|ui| {
                        ui.strong("状态");
                    });
                })
                .body(|mut body| {
                    for (idx, row) in app.mapping_rows.iter_mut().enumerate() {
                        body.row(24.0, |mut r| {
                            r.col(|ui| {
                                ui.checkbox(&mut row.enabled, "");
                            });
                            r.col(|ui| {
                                ui.monospace(&row.src_col);
                            });
                            r.col(|ui| {
                                ui.label(
                                    RichText::new(&row.src_type)
                                        .monospace()
                                        .size(11.0)
                                        .color(p.text_muted),
                                );
                            });
                            r.col(|ui| {
                                ui.add(
                                    egui::TextEdit::singleline(&mut row.tgt_col)
                                        .desired_width(f32::INFINITY),
                                );
                            });
                            r.col(|ui| {
                                let cur_label = TRANSFORM_CHOICES
                                    .iter()
                                    .find(|(k, _)| *k == row.transform.as_str())
                                    .map(|(_, l)| *l)
                                    .unwrap_or("无");
                                egui::ComboBox::from_id_salt(("tf_combo", idx))
                                    .width(92.0)
                                    .selected_text(cur_label)
                                    .show_ui(ui, |ui| {
                                        for (k, label) in TRANSFORM_CHOICES {
                                            ui.selectable_value(
                                                &mut row.transform,
                                                (*k).to_string(),
                                                *label,
                                            );
                                        }
                                    });
                            });
                            r.col(|ui| {
                                let c = match row.severity {
                                    ConversionSeverity::Lossless => p.emerald,
                                    ConversionSeverity::PrecisionAdjusted
                                    | ConversionSeverity::SemanticWarning => p.amber,
                                    ConversionSeverity::ManualRequired => p.danger,
                                };
                                ui.label(RichText::new(&row.status).size(11.0).color(c));
                            });
                        });
                    }
                });
        });

        // Right: Smart Sharding + Performance & Safety Options
        cols[1].vertical(|ui| {
            // Card: Smart Sharding
            p.card_frame().show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label(RichText::new("智能分片").strong().size(13.5));
                    if !app.recommended_key_badge.is_empty() {
                        p.pill_badge(ui, &app.recommended_key_badge, p.emerald_soft, p.emerald);
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("预览分片 SQL").clicked() {
                            app.spawn_preview_shards(ctx);
                        }
                    });
                });
                ui.horizontal_wrapped(|ui| {
                    ui.selectable_value(
                        &mut app.shard_params.mode,
                        "HASH_MOD".to_string(),
                        "哈希取模",
                    );
                    ui.selectable_value(
                        &mut app.shard_params.mode,
                        "NUMERIC".to_string(),
                        "数值区间",
                    );
                    ui.selectable_value(&mut app.shard_params.mode, "TIME".to_string(), "时间范围");
                    ui.selectable_value(
                        &mut app.shard_params.mode,
                        "CUSTOM".to_string(),
                        "自定义 WHERE",
                    );
                });
                ui.add_space(4.0);

                match app.shard_params.mode.as_str() {
                    "NUMERIC" => {
                        egui::Grid::new("shard_num_grid")
                            .num_columns(2)
                            .spacing([10.0, 6.0])
                            .show(ui, |ui| {
                                ui.label("数值/自增列:");
                                ui.text_edit_singleline(&mut app.shard_params.num_column);
                                ui.end_row();

                                ui.label("切分批次数:");
                                ui.add(
                                    egui::DragValue::new(&mut app.shard_params.num_shards)
                                        .range(1..=5000),
                                );
                                ui.end_row();
                            });
                        ui.checkbox(&mut app.shard_params.include_nulls, "包含 IS NULL 兜底分片");
                    }
                    "TIME" => {
                        egui::Grid::new("shard_time_grid")
                            .num_columns(2)
                            .spacing([10.0, 6.0])
                            .show(ui, |ui| {
                                ui.label("时间列名:");
                                ui.text_edit_singleline(&mut app.shard_params.time_column);
                                ui.end_row();

                                ui.label("切分粒度:");
                                egui::ComboBox::from_id_salt("time_gran_combo")
                                    .selected_text(&app.shard_params.time_granularity)
                                    .show_ui(ui, |ui| {
                                        for g in ["按月", "按天", "按小时"] {
                                            ui.selectable_value(
                                                &mut app.shard_params.time_granularity,
                                                g.to_string(),
                                                g,
                                            );
                                        }
                                    });
                                ui.end_row();

                                ui.label("开始时间:");
                                ui.text_edit_singleline(&mut app.shard_params.time_start);
                                ui.end_row();

                                ui.label("结束时间:");
                                ui.text_edit_singleline(&mut app.shard_params.time_end);
                                ui.end_row();
                            });
                    }
                    "CUSTOM" => {
                        ui.label("自定义 WHERE 条件列表 (每行一条):");
                        ui.add(
                            egui::TextEdit::multiline(&mut app.shard_params.custom_where)
                                .desired_rows(3)
                                .desired_width(f32::INFINITY)
                                .code_editor(),
                        );
                        ui.horizontal(|ui| {
                            ui.label("单条二次哈希列:");
                            ui.add(
                                egui::TextEdit::singleline(
                                    &mut app.shard_params.custom_auto_dist_col,
                                )
                                .desired_width(110.0)
                                .hint_text("可选"),
                            );
                            ui.label("拆分批数:");
                            ui.add(
                                egui::DragValue::new(&mut app.shard_params.custom_auto_shards)
                                    .range(1..=1024),
                            );
                        });
                    }
                    _ => {
                        egui::Grid::new("shard_hash_grid")
                            .num_columns(2)
                            .spacing([10.0, 6.0])
                            .show(ui, |ui| {
                                ui.label("分片/分布键列:");
                                ui.add(
                                    egui::TextEdit::singleline(&mut app.shard_params.dist_column)
                                        .hint_text("留空自动探测"),
                                );
                                ui.end_row();

                                ui.label("分片数量:");
                                ui.add(
                                    egui::DragValue::new(&mut app.shard_params.dist_shards)
                                        .range(1..=2048),
                                );
                                ui.end_row();

                                ui.label("附加 WHERE:");
                                ui.text_edit_singleline(&mut app.shard_params.dist_base_filter);
                                ui.end_row();
                            });
                        ui.checkbox(
                            &mut app.shard_params.dist_include_nulls,
                            "包含 IS NULL 兜底分片",
                        );
                    }
                }
            });

            ui.add_space(8.0);

            // Card: Performance & Safety Options
            p.card_frame().show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label(RichText::new("性能与安全选项").strong().size(13.5));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("手动恢复索引").clicked() {
                            app.spawn_restore_indexes(ctx);
                        }
                    });
                });

                egui::Grid::new("tuning_grid")
                    .num_columns(4)
                    .spacing([10.0, 6.0])
                    .show(ui, |ui| {
                        ui.label("并发度:");
                        ui.add(
                            egui::DragValue::new(&mut app.tuning.concurrency)
                                .range(1..=32)
                                .suffix(" 线程"),
                        );
                        ui.label("流块大小:");
                        egui::ComboBox::from_id_salt("chunk_kb_combo")
                            .selected_text(format!("{} KB", app.tuning.copy_chunk_kb))
                            .show_ui(ui, |ui| {
                                for kb in [128u32, 256, 512, 1024, 2048] {
                                    ui.selectable_value(
                                        &mut app.tuning.copy_chunk_kb,
                                        kb,
                                        format!("{kb} KB"),
                                    );
                                }
                            });
                        ui.end_row();

                        ui.label("WAL 限流:");
                        ui.add(
                            egui::DragValue::new(&mut app.tuning.wal_lag_threshold_gb)
                                .range(0.0..=100.0)
                                .speed(0.5)
                                .suffix(" GB"),
                        );
                        ui.label("分片休眠:");
                        ui.add(
                            egui::DragValue::new(&mut app.tuning.shard_sleep_sec)
                                .range(0.0..=60.0)
                                .speed(0.5)
                                .suffix(" s"),
                        );
                        ui.end_row();

                        ui.label("归档压缩:");
                        egui::ComboBox::from_id_salt("archive_fmt_combo")
                            .selected_text(match app.archive_format_choice.as_str() {
                                "csv_zst" => "Zstd (.csv.zst)",
                                "csv_gz" => "Gzip Lv.1 (.csv.gz)",
                                "csv_gz_6" => "Gzip Lv.6 (.csv.gz)",
                                _ => "不压缩 (.csv)",
                            })
                            .show_ui(ui, |ui| {
                                ui.selectable_value(
                                    &mut app.archive_format_choice,
                                    "csv_zst".to_string(),
                                    "Zstd (.csv.zst 极速高压缩)",
                                );
                                ui.selectable_value(
                                    &mut app.archive_format_choice,
                                    "csv_gz".to_string(),
                                    "Gzip Lv.1 (.csv.gz)",
                                );
                                ui.selectable_value(
                                    &mut app.archive_format_choice,
                                    "csv_gz_6".to_string(),
                                    "Gzip Lv.6 (.csv.gz)",
                                );
                                ui.selectable_value(
                                    &mut app.archive_format_choice,
                                    "csv".to_string(),
                                    "不压缩 (.csv)",
                                );
                            });
                        ui.label("列式批大小:");
                        ui.add(
                            egui::DragValue::new(&mut app.tuning.batch_size)
                                .range(256..=65536)
                                .suffix(" 行"),
                        );
                        ui.end_row();
                    });

                ui.add_space(4.0);
                ui.checkbox(
                    &mut app.tuning.drop_and_rebuild_indexes,
                    "导入前备份并卸载索引，完成后自动重建",
                );
                ui.checkbox(
                    &mut app.tuning.prefer_server_side_sql,
                    "同实例优先走 Tier 1 服务端直传 (INSERT ... SELECT)",
                );
                ui.checkbox(
                    &mut app.tuning.strip_nul_bytes,
                    "自动清洗字符串 0x00 空字节 (PG/DWS 兼容)",
                );
                ui.horizontal_wrapped(|ui| {
                    ui.checkbox(&mut app.tuning.disable_autovacuum, "导入期关闭 Autovacuum");
                    ui.checkbox(&mut app.force_new_job, "强制新建(忽略断点)");
                    ui.checkbox(&mut app.retry_failed_only, "仅重试失败分片");
                });
            });
        });
    });

    ui.add_space(8.0);

    // Bottom Launch Action Bar
    p.card_frame().show(ui, |ui| {
        ui.horizontal_wrapped(|ui| {
            let summary = match app.job_mode {
                JobMode::DbSync => format!(
                    "同步: {}.{}  ->  {}.{}  |  并发 {} 线程 · {} 模式",
                    app.src_schema,
                    if app.src_table.is_empty() {
                        "<未选源表>"
                    } else {
                        &app.src_table
                    },
                    app.tgt_schema,
                    if app.tgt_table.is_empty() {
                        if app.src_table.is_empty() {
                            "<目标表>"
                        } else {
                            &app.src_table
                        }
                    } else {
                        &app.tgt_table
                    },
                    app.tuning.concurrency,
                    app.shard_params.mode
                ),
                JobMode::LocalBackup => format!(
                    "本地归档: {}.{}  ->  {} ({})",
                    app.src_schema, app.src_table, app.local_dir, app.archive_format_choice
                ),
                JobMode::LocalRestore => format!(
                    "本地还原: {}  ->  {}.{}",
                    app.local_dir, app.tgt_schema, app.tgt_table
                ),
            };
            ui.label(RichText::new(summary).strong().color(p.text_main));

            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                let running = app.telemetry.is_running;
                if ui
                    .add_enabled(
                        !running,
                        egui::Button::new(
                            RichText::new("▶ 启动迁移任务")
                                .color(Color32::WHITE)
                                .strong()
                                .size(13.5),
                        )
                        .fill(p.brand)
                        .min_size(egui::vec2(130.0, 32.0)),
                    )
                    .clicked()
                {
                    app.request_start_job(ctx);
                }

                if running {
                    if ui
                        .add(
                            egui::Button::new(RichText::new("强行中止").color(Color32::WHITE))
                                .fill(p.danger),
                        )
                        .clicked()
                    {
                        app.orchestrator.request_force_abort();
                    }
                    if ui
                        .add(
                            egui::Button::new(RichText::new("安全暂停").color(Color32::WHITE))
                                .fill(p.amber),
                        )
                        .clicked()
                    {
                        app.orchestrator.request_safe_stop();
                    }
                }
            });
        });
    });
}

fn render_endpoint_box(app: &mut DesktopApp, ui: &mut egui::Ui, p: &ThemePalette, is_source: bool) {
    let (tag, bg, fg) = if is_source {
        ("源端", p.brand_soft, p.brand)
    } else {
        ("目标端", p.emerald_soft, p.emerald)
    };
    egui::Frame::new()
        .fill(p.subtle)
        .stroke(egui::Stroke::new(1.0_f32, p.border))
        .corner_radius(egui::CornerRadius::same(6))
        .inner_margin(egui::Margin::same(8))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                p.pill_badge(ui, tag, bg, fg);
                let selected_id = if is_source {
                    &mut app.src_conn_id
                } else {
                    &mut app.tgt_conn_id
                };
                let label = app
                    .connections
                    .iter()
                    .find(|c| c.id == *selected_id)
                    .map(|c| format!("[{}] {}", c.db_type.as_str(), c.name))
                    .unwrap_or_else(|| "请选择连接...".to_string());
                egui::ComboBox::from_id_salt(if is_source {
                    "src_conn_combo"
                } else {
                    "tgt_conn_combo"
                })
                .width(ui.available_width())
                .selected_text(label)
                .show_ui(ui, |ui| {
                    for c in &app.connections {
                        ui.selectable_value(
                            selected_id,
                            c.id.clone(),
                            format!(
                                "[{}][{}] {}",
                                c.env_tag.as_str(),
                                c.db_type.as_str(),
                                c.name
                            ),
                        );
                    }
                });
            });
            ui.add_space(4.0);
            ui.horizontal(|ui| {
                ui.label("Schema:");
                let sch = if is_source {
                    &mut app.src_schema
                } else {
                    &mut app.tgt_schema
                };
                ui.add(egui::TextEdit::singleline(sch).desired_width(90.0));
                ui.label("表名:");
                let tbl = if is_source {
                    &mut app.src_table
                } else {
                    &mut app.tgt_table
                };
                ui.add(
                    egui::TextEdit::singleline(tbl)
                        .hint_text(if is_source {
                            "左侧点选或输入源表名"
                        } else {
                            "留空默认与源表同名"
                        })
                        .desired_width(f32::INFINITY),
                );
            });
        });
}

fn render_local_dir_box(app: &mut DesktopApp, ui: &mut egui::Ui, p: &ThemePalette, title: &str) {
    egui::Frame::new()
        .fill(p.subtle)
        .stroke(egui::Stroke::new(1.0_f32, p.border))
        .corner_radius(egui::CornerRadius::same(6))
        .inner_margin(egui::Margin::same(8))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                p.pill_badge(ui, "本地磁盘", p.amber_soft, p.amber);
                ui.label(RichText::new(title).strong().size(12.0));
            });
            ui.add_space(4.0);
            ui.horizontal(|ui| {
                ui.add(
                    egui::TextEdit::singleline(&mut app.local_dir)
                        .hint_text("选择或输入本地绝对路径")
                        .desired_width((ui.available_width() - 155.0).max(120.0)),
                );
                if ui.button("选择目录").clicked() {
                    let mut dialog = rfd::FileDialog::new().set_title("选择本地分片归档目录");
                    let cur = std::path::PathBuf::from(app.local_dir.trim());
                    if cur.is_dir() {
                        dialog = dialog.set_directory(&cur);
                    }
                    if let Some(picked) = dialog.pick_folder() {
                        app.local_dir = picked.to_string_lossy().to_string();
                        app.push_toast(ToastKind::Success, "已选择归档目录");
                    }
                }
                if ui.button("打开").clicked() {
                    match validate_local_dir(&app.local_dir) {
                        Ok(dir) => {
                            if let Err(e) = std::fs::create_dir_all(&dir) {
                                app.push_toast(ToastKind::Error, format!("创建目录失败: {e}"));
                            } else if let Err(e) = open::that_detached(&dir) {
                                app.push_toast(
                                    ToastKind::Error,
                                    format!("无法打开文件管理器: {e}"),
                                );
                            }
                        }
                        Err(e) => app.push_toast(ToastKind::Error, e.to_string()),
                    }
                }
            });
        });
}
