//! Tab 2 (Live Monitor + Throughput Sparkline + Logs),
//! Tab 3 (Cross-DB Reconciliation + Schema Diff),
//! Tab 4 (Server Session Radar),
//! Tab 5 (Security Audit Logs),
//! plus native Modals (Connection Editor, SQL Preview, Confirmation) & Toast notifications.

use crate::state::{DesktopApp, PendingConfirm, SqlPreviewModal, ToastKind};
use crate::theme::{format_bytes, ThemePalette};
use eframe::egui::{self, Color32, Pos2, RichText, Stroke};
use egui_extras::{Column, TableBuilder};
use migrator_model::{DbKind, EnvTag};

pub fn render_tab_monitor(app: &mut DesktopApp, ui: &mut egui::Ui, p: &ThemePalette) {
    // KPI Strip
    ui.columns(4, |cols| {
        p.card_frame().show(&mut cols[0], |ui| {
            ui.label(RichText::new("总体进度").size(11.5).color(p.text_muted));
            let pct = (app.telemetry.pct / 100.0).clamp(0.0, 1.0) as f32;
            ui.label(
                RichText::new(format!("{:.1}%", app.telemetry.pct))
                    .size(20.0)
                    .strong()
                    .color(p.brand),
            );
            ui.add(egui::ProgressBar::new(pct).animate(app.telemetry.is_running));
        });

        p.card_frame().show(&mut cols[1], |ui| {
            ui.label(RichText::new("已迁移数据量").size(11.5).color(p.text_muted));
            ui.label(
                RichText::new(format!("{} 行", app.telemetry.rows_total))
                    .size(18.0)
                    .strong()
                    .monospace(),
            );
            ui.label(
                RichText::new(format!(
                    "{} · 耗时 {:.1}s",
                    format_bytes(app.telemetry.bytes_total),
                    app.telemetry.elapsed_sec
                ))
                .size(11.5)
                .color(p.text_muted),
            );
        });

        p.card_frame().show(&mut cols[2], |ui| {
            let mbps = if app.telemetry.elapsed_sec > 0.05 {
                app.telemetry.bytes_total as f64 / (1024.0 * 1024.0) / app.telemetry.elapsed_sec
            } else {
                0.0
            };
            ui.horizontal(|ui| {
                ui.label(RichText::new("平均吞吐速率").size(11.5).color(p.text_muted));
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    ui.label(
                        RichText::new(format!("{mbps:.2} MB/s"))
                            .strong()
                            .monospace()
                            .color(p.emerald),
                    );
                });
            });
            paint_sparkline(ui, &app.speed_history, p);
        });

        p.card_frame().show(&mut cols[3], |ui| {
            ui.label(RichText::new("分片与通道").size(11.5).color(p.text_muted));
            ui.label(
                RichText::new(format!(
                    "{} / {} 分片 · {} 活跃",
                    app.telemetry.completed,
                    app.telemetry.total,
                    app.telemetry.active_shards.len()
                ))
                .size(16.0)
                .strong(),
            );
            let tier = if app.telemetry.transfer_tier.is_empty() {
                "待协商通道"
            } else {
                &app.telemetry.transfer_tier
            };
            ui.label(RichText::new(tier).size(11.0).color(p.brand));
        });
    });

    ui.add_space(8.0);

    // Split: Shards Table (Top) + Streaming Log Console (Bottom)
    p.card_frame().show(ui, |ui| {
        ui.horizontal_wrapped(|ui| {
            ui.label(RichText::new("分片断点执行明细").strong().size(13.5));
            ui.add_space(8.0);
            for (k, label) in [
                ("ALL", "全部"),
                ("RUNNING", "运行中"),
                ("FAILED", "失败"),
                ("PENDING", "待处理"),
                ("SUCCESS", "已完成"),
            ] {
                ui.selectable_value(&mut app.shard_filter, k.to_string(), label);
            }
            if !app.telemetry.last_summary.is_empty() {
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    ui.label(
                        RichText::new(&app.telemetry.last_summary)
                            .size(11.5)
                            .color(p.emerald),
                    );
                });
            }
        });
        ui.add_space(4.0);

        let filtered: Vec<&migrator_model::ShardRecord> = app
            .all_shards
            .iter()
            .filter(|s| app.shard_filter == "ALL" || s.status == app.shard_filter)
            .collect();

        TableBuilder::new(ui)
            .id_salt("shards_monitor_table")
            .striped(true)
            .resizable(true)
            .min_scrolled_height(170.0)
            .max_scroll_height(210.0)
            .column(Column::exact(52.0))
            .column(Column::exact(82.0))
            .column(Column::initial(260.0).at_least(120.0))
            .column(Column::exact(88.0))
            .column(Column::exact(85.0))
            .column(Column::exact(68.0))
            .column(Column::remainder().at_least(120.0))
            .header(22.0, |mut h| {
                for title in [
                    "分片#",
                    "状态",
                    "WHERE 范围",
                    "行数",
                    "字节",
                    "耗时",
                    "错误/文件",
                ] {
                    h.col(|ui| {
                        ui.strong(title);
                    });
                }
            })
            .body(|mut body| {
                for s in filtered {
                    body.row(22.0, |mut r| {
                        r.col(|ui| {
                            ui.monospace(format!("#{}", s.shard_id));
                        });
                        r.col(|ui| {
                            let (bg, fg) = match s.status.as_str() {
                                "SUCCESS" => (p.emerald_soft, p.emerald),
                                "RUNNING" => (p.brand_soft, p.brand),
                                "FAILED" => (p.danger_soft, p.danger),
                                _ => (p.subtle, p.text_muted),
                            };
                            p.pill_badge(ui, &s.status, bg, fg);
                        });
                        r.col(|ui| {
                            ui.label(RichText::new(&s.where_clause).monospace().size(11.0));
                        });
                        r.col(|ui| {
                            ui.monospace(s.rows_transferred.to_string());
                        });
                        r.col(|ui| {
                            ui.monospace(format_bytes(s.bytes_transferred));
                        });
                        r.col(|ui| {
                            ui.monospace(format!("{:.2}s", s.duration_sec));
                        });
                        r.col(|ui| {
                            if !s.error_msg.is_empty() {
                                ui.label(RichText::new(&s.error_msg).size(11.0).color(p.danger));
                            } else if !s.file_path.is_empty() {
                                ui.label(
                                    RichText::new(&s.file_path)
                                        .monospace()
                                        .size(11.0)
                                        .color(p.text_muted),
                                );
                            }
                        });
                    });
                }
            });
    });

    ui.add_space(8.0);

    // Live Streaming Log Console
    p.card_frame().show(ui, |ui| {
        ui.horizontal(|ui| {
            ui.label(RichText::new("实时运行日志").strong().size(13.5));
            ui.add(
                egui::TextEdit::singleline(&mut app.log_filter)
                    .hint_text("过滤关键字...")
                    .desired_width(180.0),
            );
            ui.checkbox(&mut app.log_auto_scroll, "自动滚动");
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.small_button("清空日志").clicked() {
                    app.orchestrator.clear_logs();
                    app.logs.clear();
                }
            });
        });
        ui.add_space(4.0);

        let kw = app.log_filter.trim().to_lowercase();
        egui::Frame::new()
            .fill(p.console_bg)
            .corner_radius(egui::CornerRadius::same(6))
            .inner_margin(egui::Margin::same(8))
            .show(ui, |ui| {
                egui::ScrollArea::vertical()
                    .id_salt("log_console_scroll")
                    .stick_to_bottom(app.log_auto_scroll)
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        for entry in &app.logs {
                            if !kw.is_empty() && !entry.text.to_lowercase().contains(&kw) {
                                continue;
                            }
                            let color = match entry.level.as_str() {
                                "error" => Color32::from_rgb(248, 113, 113),
                                "warn" => Color32::from_rgb(251, 191, 36),
                                "success" => Color32::from_rgb(52, 211, 153),
                                "banner" => Color32::from_rgb(96, 165, 250),
                                _ => p.console_fg,
                            };
                            ui.label(
                                RichText::new(&entry.text)
                                    .monospace()
                                    .size(11.5)
                                    .color(color),
                            );
                        }
                    });
            });
    });
}

fn paint_sparkline(ui: &mut egui::Ui, samples: &std::collections::VecDeque<f32>, p: &ThemePalette) {
    let desired = egui::vec2(ui.available_width().max(80.0), 34.0);
    let (rect, _) = ui.allocate_exact_size(desired, egui::Sense::hover());
    let painter = ui.painter_at(rect);
    painter.rect_filled(rect, 4.0, p.subtle);

    if samples.len() < 2 {
        return;
    }
    let max_v = samples.iter().copied().fold(1.0_f32, f32::max);
    let step_x = rect.width() / (samples.len() - 1) as f32;
    let pts: Vec<Pos2> = samples
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            let x = rect.left() + i as f32 * step_x;
            let norm = (v / max_v).clamp(0.0, 1.0);
            let y = rect.bottom() - 3.0 - norm * (rect.height() - 6.0);
            Pos2::new(x, y)
        })
        .collect();
    painter.add(egui::Shape::line(pts, Stroke::new(1.8_f32, p.emerald)));
}

pub fn render_tab_recon_diff(
    app: &mut DesktopApp,
    ui: &mut egui::Ui,
    ctx: &egui::Context,
    p: &ThemePalette,
) {
    // Card 1: Financial Reconciliation
    p.card_frame().show(ui, |ui| {
        ui.horizontal_wrapped(|ui| {
            ui.label(
                RichText::new("跨库金融级数据轧差核对 (COUNT + SUM)")
                    .strong()
                    .size(13.5),
            );
            ui.label(
                RichText::new("直接复用「任务配置」中选定的源端与目标端表")
                    .size(11.5)
                    .color(p.text_muted),
            );
        });
        ui.add_space(4.0);
        ui.horizontal_wrapped(|ui| {
            ui.label("WHERE 过滤:");
            ui.add(egui::TextEdit::singleline(&mut app.recon_where).desired_width(180.0));
            ui.label("SUM 数值列(逗号分隔):");
            ui.add(
                egui::TextEdit::singleline(&mut app.recon_sum_cols)
                    .hint_text("例如: amount,balance")
                    .desired_width(220.0),
            );
            if ui
                .add_enabled(
                    !app.recon_running,
                    egui::Button::new(RichText::new("执行轧差核对").color(Color32::WHITE))
                        .fill(p.brand),
                )
                .clicked()
            {
                app.spawn_run_reconciliation(ctx);
            }
            if app.recon_running {
                ui.spinner();
            }
        });

        if let Some(rep) = &app.recon_report {
            ui.add_space(6.0);
            ui.horizontal(|ui| {
                let (bg, fg, lbl) = if rep.all_matched {
                    (p.emerald_soft, p.emerald, "✓ 全部指标完全一致")
                } else {
                    (p.danger_soft, p.danger, "✕ 存在数据差异")
                };
                p.pill_badge(ui, lbl, bg, fg);
                ui.label(
                    RichText::new(format!(
                        "{} vs {} · 耗时 {} ms",
                        rep.source_table, rep.target_table, rep.duration_ms
                    ))
                    .size(11.5)
                    .color(p.text_muted),
                );
            });
            ui.add_space(4.0);
            TableBuilder::new(ui)
                .id_salt("recon_table")
                .striped(true)
                .min_scrolled_height(100.0)
                .max_scroll_height(180.0)
                .column(Column::initial(160.0))
                .column(Column::initial(180.0))
                .column(Column::initial(180.0))
                .column(Column::initial(140.0))
                .column(Column::remainder())
                .header(22.0, |mut h| {
                    for t in ["核对指标", "源端值", "目标端值", "差值", "结论"] {
                        h.col(|ui| {
                            ui.strong(t);
                        });
                    }
                })
                .body(|mut body| {
                    for m in &rep.metrics {
                        body.row(22.0, |mut r| {
                            r.col(|ui| {
                                ui.monospace(&m.metric_name);
                            });
                            r.col(|ui| {
                                ui.monospace(&m.source_value);
                            });
                            r.col(|ui| {
                                ui.monospace(&m.target_value);
                            });
                            r.col(|ui| {
                                ui.monospace(&m.diff_value);
                            });
                            r.col(|ui| {
                                if m.matched {
                                    p.pill_badge(ui, "一致", p.emerald_soft, p.emerald);
                                } else {
                                    p.pill_badge(ui, "差异", p.danger_soft, p.danger);
                                }
                            });
                        });
                    }
                });
        }
    });

    ui.add_space(8.0);

    // Card 2: Cross-DB Schema Diff & ALTER Script
    p.card_frame().show(ui, |ui| {
        ui.horizontal_wrapped(|ui| {
            ui.label(
                RichText::new("跨库表结构比对 (Schema Diff)")
                    .strong()
                    .size(13.5),
            );
            if ui
                .add_enabled(!app.diff_running, egui::Button::new("执行结构比对"))
                .clicked()
            {
                app.spawn_run_schema_diff(ctx);
            }
            if app.diff_running {
                ui.spinner();
            }
            if let Some(rep) = &app.diff_report {
                if ui.button("查看/复制 ALTER 脚本").clicked() {
                    app.sql_preview = SqlPreviewModal {
                        open: true,
                        title: "跨库 Schema Diff ALTER 脚本".to_string(),
                        meta: format!("{} -> {}", rep.source_table, rep.target_table),
                        content: if rep.alter_script.trim().is_empty() {
                            "-- 两端表结构完全一致，无需变更。".to_string()
                        } else {
                            rep.alter_script.clone()
                        },
                    };
                }
            }
        });

        if let Some(rep) = &app.diff_report {
            ui.add_space(4.0);
            TableBuilder::new(ui)
                .id_salt("diff_table")
                .striped(true)
                .min_scrolled_height(150.0)
                .max_scroll_height(260.0)
                .column(Column::initial(140.0))
                .column(Column::initial(120.0))
                .column(Column::initial(140.0))
                .column(Column::initial(140.0))
                .column(Column::remainder())
                .header(22.0, |mut h| {
                    for t in ["列名", "差异类型", "源类型", "目标类型", "建议变更 SQL"]
                    {
                        h.col(|ui| {
                            ui.strong(t);
                        });
                    }
                })
                .body(|mut body| {
                    for item in &rep.items {
                        body.row(22.0, |mut r| {
                            r.col(|ui| {
                                ui.monospace(&item.column_name);
                            });
                            r.col(|ui| {
                                let (bg, fg) = match item.diff_kind.as_str() {
                                    "MATCHED" => (p.emerald_soft, p.emerald),
                                    "SOURCE_ONLY" | "TARGET_ONLY" => (p.danger_soft, p.danger),
                                    _ => (p.amber_soft, p.amber),
                                };
                                p.pill_badge(ui, &item.diff_kind, bg, fg);
                            });
                            r.col(|ui| {
                                ui.monospace(item.source_type.as_deref().unwrap_or("-"));
                            });
                            r.col(|ui| {
                                ui.monospace(item.target_type.as_deref().unwrap_or("-"));
                            });
                            r.col(|ui| {
                                ui.monospace(item.suggested_sql.as_deref().unwrap_or(""));
                            });
                        });
                    }
                });
        }
    });
}

pub fn render_tab_radar(
    app: &mut DesktopApp,
    ui: &mut egui::Ui,
    ctx: &egui::Context,
    p: &ThemePalette,
) {
    p.card_frame().show(ui, |ui| {
        ui.horizontal_wrapped(|ui| {
            ui.label(RichText::new("服务端活跃会话雷达").strong().size(13.5));
            let label = app
                .conn_by_id(&app.radar_conn_id)
                .map(|c| format!("[{}] {}", c.db_type.as_str(), c.name))
                .unwrap_or_else(|| "选择监控连接...".to_string());
            egui::ComboBox::from_id_salt("radar_conn_combo")
                .selected_text(label)
                .show_ui(ui, |ui| {
                    for c in &app.connections {
                        ui.selectable_value(
                            &mut app.radar_conn_id,
                            c.id.clone(),
                            format!("[{}] {}", c.db_type.as_str(), c.name),
                        );
                    }
                });
            ui.checkbox(&mut app.radar_include_all, "显示全部活跃 SQL");
            ui.checkbox(&mut app.radar_auto_refresh, "3s 自动刷新");
            if ui
                .add_enabled(!app.radar_loading, egui::Button::new("↻ 刷新会话"))
                .clicked()
            {
                app.spawn_refresh_radar(ctx);
            }
            if app.radar_loading {
                ui.spinner();
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                p.pill_badge(
                    ui,
                    &format!("WAL 延迟: {}", format_bytes(app.radar_wal_lag_bytes)),
                    if app.radar_wal_lag_bytes > 1024 * 1024 * 1024 {
                        p.danger_soft
                    } else {
                        p.emerald_soft
                    },
                    if app.radar_wal_lag_bytes > 1024 * 1024 * 1024 {
                        p.danger
                    } else {
                        p.emerald
                    },
                );
            });
        });

        ui.add_space(6.0);

        let mut selected = app.radar_selected_idx;
        TableBuilder::new(ui)
            .id_salt("radar_table")
            .striped(true)
            .resizable(true)
            .min_scrolled_height(220.0)
            .max_scroll_height(300.0)
            .column(Column::exact(76.0))
            .column(Column::initial(90.0))
            .column(Column::initial(110.0))
            .column(Column::initial(85.0))
            .column(Column::exact(68.0))
            .column(Column::remainder())
            .header(22.0, |mut h| {
                for t in ["PID", "用户", "客户端 IP", "状态", "耗时(s)", "SQL 摘要"] {
                    h.col(|ui| {
                        ui.strong(t);
                    });
                }
            })
            .body(|mut body| {
                for (i, row) in app.radar_rows.iter().enumerate() {
                    body.row(24.0, |mut r| {
                        r.col(|ui| {
                            if ui
                                .selectable_label(selected == Some(i), row.pid.to_string())
                                .clicked()
                            {
                                selected = Some(i);
                            }
                        });
                        r.col(|ui| {
                            ui.label(&row.username);
                        });
                        r.col(|ui| {
                            ui.monospace(&row.client_ip);
                        });
                        r.col(|ui| {
                            ui.label(&row.state);
                        });
                        r.col(|ui| {
                            ui.monospace(row.elapsed_sec.to_string());
                        });
                        r.col(|ui| {
                            let preview: String = row.full_query.chars().take(120).collect();
                            ui.monospace(preview);
                        });
                    });
                }
            });
        app.radar_selected_idx = selected;

        ui.add_space(6.0);
        ui.horizontal(|ui| {
            let sel_pid = app
                .radar_selected_idx
                .and_then(|i| app.radar_rows.get(i))
                .map(|r| r.pid);
            if ui
                .add_enabled(sel_pid.is_some(), egui::Button::new("取消查询 (Cancel)"))
                .clicked()
            {
                if let Some(pid) = sel_pid {
                    let cid = app.radar_conn_id.clone();
                    app.spawn_radar_cancel_pid(ctx, cid, pid, false);
                }
            }
            if ui
                .add_enabled(
                    sel_pid.is_some(),
                    egui::Button::new(RichText::new("强杀会话 (Kill)").color(Color32::WHITE))
                        .fill(p.danger),
                )
                .clicked()
            {
                if let Some(pid) = sel_pid {
                    app.pending_confirm = Some(PendingConfirm::RadarKillPid {
                        conn_id: app.radar_conn_id.clone(),
                        pid,
                    });
                }
            }
        });

        ui.add_space(6.0);
        let detail = app
            .radar_selected_idx
            .and_then(|i| app.radar_rows.get(i))
            .map(|r| r.full_query.as_str())
            .unwrap_or("点击上方会话 PID 查看完整 SQL...");
        egui::Frame::new()
            .fill(p.console_bg)
            .corner_radius(egui::CornerRadius::same(6))
            .inner_margin(egui::Margin::same(8))
            .show(ui, |ui| {
                egui::ScrollArea::vertical()
                    .id_salt("radar_sql_scroll")
                    .max_height(130.0)
                    .show(ui, |ui| {
                        ui.label(
                            RichText::new(detail)
                                .monospace()
                                .size(11.5)
                                .color(p.console_fg),
                        );
                    });
            });
    });
}

pub fn render_tab_audit(
    app: &mut DesktopApp,
    ui: &mut egui::Ui,
    ctx: &egui::Context,
    p: &ThemePalette,
) {
    p.card_frame().show(ui, |ui| {
        ui.horizontal(|ui| {
            ui.label(
                RichText::new("安全操作审计留痕 (SQLite WAL)")
                    .strong()
                    .size(13.5),
            );
            ui.label(
                RichText::new(format!("数据目录: {}", app.data_dir_label))
                    .size(11.0)
                    .color(p.text_muted),
            );
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui
                    .add_enabled(!app.audit_loading, egui::Button::new("↻ 刷新审计日志"))
                    .clicked()
                {
                    app.spawn_refresh_audit_logs(ctx);
                }
            });
        });
        ui.add_space(6.0);

        TableBuilder::new(ui)
            .id_salt("audit_table")
            .striped(true)
            .resizable(true)
            .min_scrolled_height(380.0)
            .column(Column::initial(142.0))
            .column(Column::exact(58.0))
            .column(Column::exact(76.0))
            .column(Column::initial(110.0))
            .column(Column::initial(105.0))
            .column(Column::initial(145.0))
            .column(Column::exact(78.0))
            .column(Column::exact(68.0))
            .column(Column::remainder())
            .header(22.0, |mut h| {
                for t in [
                    "时间",
                    "环境",
                    "引擎",
                    "连接",
                    "操作",
                    "目标对象",
                    "状态",
                    "耗时ms",
                    "说明/错误",
                ] {
                    h.col(|ui| {
                        ui.strong(t);
                    });
                }
            })
            .body(|mut body| {
                for log in &app.audit_logs {
                    body.row(22.0, |mut r| {
                        r.col(|ui| {
                            ui.monospace(&log.timestamp);
                        });
                        r.col(|ui| {
                            ui.label(log.env_tag.as_str());
                        });
                        r.col(|ui| {
                            ui.label(log.db_kind.as_str());
                        });
                        r.col(|ui| {
                            ui.label(&log.conn_name);
                        });
                        r.col(|ui| {
                            ui.monospace(&log.action_type);
                        });
                        r.col(|ui| {
                            ui.monospace(&log.target_object);
                        });
                        r.col(|ui| {
                            let (bg, fg) = match log.status.as_str() {
                                "SUCCESS" => (p.emerald_soft, p.emerald),
                                "BLOCKED" | "FAILED" => (p.danger_soft, p.danger),
                                _ => (p.amber_soft, p.amber),
                            };
                            p.pill_badge(ui, &log.status, bg, fg);
                        });
                        r.col(|ui| {
                            ui.monospace(log.duration_ms.to_string());
                        });
                        r.col(|ui| {
                            let msg = if !log.error_msg.is_empty() {
                                &log.error_msg
                            } else {
                                &log.detail_json
                            };
                            ui.label(RichText::new(msg).size(11.0).color(p.text_muted));
                        });
                    });
                }
            });
    });
}

pub fn render_modals_and_toasts(app: &mut DesktopApp, ctx: &egui::Context, p: &ThemePalette) {
    // MODAL 1: Add / Edit Connection
    if app.conn_form.open {
        let mut open = app.conn_form.open;
        let title = if app.conn_form.id.is_empty() {
            "新建数据库连接"
        } else {
            "编辑数据库连接"
        };
        egui::Window::new(title)
            .open(&mut open)
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .min_width(500.0)
            .show(ctx, |ui| {
                egui::Grid::new("conn_form_grid")
                    .num_columns(2)
                    .spacing([12.0, 8.0])
                    .show(ui, |ui| {
                        ui.label("连接名称:");
                        ui.add(
                            egui::TextEdit::singleline(&mut app.conn_form.name)
                                .hint_text("例如: 生产 DWS 集群")
                                .desired_width(320.0),
                        );
                        ui.end_row();

                        ui.label("数据库类型:");
                        let prev_kind = app.conn_form.db_type;
                        egui::ComboBox::from_id_salt("conn_modal_type")
                            .width(320.0)
                            .selected_text(app.conn_form.db_type.as_str())
                            .show_ui(ui, |ui| {
                                for d in &app.dialects {
                                    ui.selectable_value(
                                        &mut app.conn_form.db_type,
                                        d.db_kind,
                                        format!("{} ({})", d.display_name, d.db_kind.as_str()),
                                    );
                                }
                            });
                        if app.conn_form.db_type != prev_kind {
                            app.conn_form.port_str =
                                app.conn_form.db_type.default_port().to_string();
                            if app.conn_form.db_type == DbKind::Sqlite {
                                app.conn_form.host = "local".to_string();
                            }
                        }
                        ui.end_row();

                        ui.label("环境分级:");
                        let prev_env = app.conn_form.env_tag;
                        egui::ComboBox::from_id_salt("conn_modal_env")
                            .width(320.0)
                            .selected_text(app.conn_form.env_tag.as_str())
                            .show_ui(ui, |ui| {
                                ui.selectable_value(
                                    &mut app.conn_form.env_tag,
                                    EnvTag::Dev,
                                    "DEV (开发环境)",
                                );
                                ui.selectable_value(
                                    &mut app.conn_form.env_tag,
                                    EnvTag::Uat,
                                    "UAT (准生产/测试)",
                                );
                                ui.selectable_value(
                                    &mut app.conn_form.env_tag,
                                    EnvTag::Prod,
                                    "PROD (生产环境)",
                                );
                            });
                        if app.conn_form.env_tag != prev_env
                            && app.conn_form.env_tag == EnvTag::Prod
                        {
                            app.conn_form.readonly_lock = true;
                        }
                        ui.end_row();

                        ui.label("写入保护:");
                        ui.checkbox(
                            &mut app.conn_form.readonly_lock,
                            "开启内核只读锁 (禁写/禁删/禁 TRUNCATE)",
                        );
                        ui.end_row();

                        ui.label("主机地址:");
                        ui.add(
                            egui::TextEdit::singleline(&mut app.conn_form.host)
                                .desired_width(320.0),
                        );
                        ui.end_row();

                        ui.label("端口 (Port):");
                        ui.add(
                            egui::TextEdit::singleline(&mut app.conn_form.port_str)
                                .desired_width(120.0),
                        );
                        ui.end_row();

                        ui.label("数据库名 / 文件:");
                        ui.horizontal(|ui| {
                            let w = if app.conn_form.db_type == DbKind::Sqlite {
                                235.0
                            } else {
                                320.0
                            };
                            ui.add(
                                egui::TextEdit::singleline(&mut app.conn_form.dbname)
                                    .desired_width(w),
                            );
                            if app.conn_form.db_type == DbKind::Sqlite
                                && ui.button("选择文件").clicked()
                            {
                                if let Some(path) = rfd::FileDialog::new()
                                    .set_title("选择 SQLite 数据库文件")
                                    .add_filter("SQLite 数据库", &["db", "sqlite", "sqlite3"])
                                    .pick_file()
                                {
                                    app.conn_form.dbname = path.to_string_lossy().to_string();
                                }
                            }
                        });
                        ui.end_row();

                        ui.label("默认 Schema:");
                        ui.add(
                            egui::TextEdit::singleline(&mut app.conn_form.schema)
                                .desired_width(320.0),
                        );
                        ui.end_row();

                        ui.label("用户名:");
                        ui.add(
                            egui::TextEdit::singleline(&mut app.conn_form.user)
                                .desired_width(320.0),
                        );
                        ui.end_row();

                        ui.label("密码 (AEAD 加密):");
                        ui.add(
                            egui::TextEdit::singleline(&mut app.conn_form.password)
                                .password(true)
                                .hint_text(if app.conn_form.has_password {
                                    "已加密保存（留空不变）"
                                } else {
                                    "输入连接密码"
                                })
                                .desired_width(320.0),
                        );
                        ui.end_row();
                    });

                if let Some((ok, msg)) = &app.conn_form.test_feedback {
                    ui.add_space(6.0);
                    p.pill_badge(
                        ui,
                        msg,
                        if *ok { p.emerald_soft } else { p.danger_soft },
                        if *ok { p.emerald } else { p.danger },
                    );
                }

                ui.add_space(10.0);
                ui.separator();
                ui.horizontal(|ui| {
                    if ui
                        .add_enabled(!app.conn_form.testing, egui::Button::new("测试连接"))
                        .clicked()
                    {
                        app.spawn_test_conn_modal(ctx);
                    }
                    if app.conn_form.testing {
                        ui.spinner();
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add(
                                egui::Button::new(
                                    RichText::new("保存连接").color(Color32::WHITE).strong(),
                                )
                                .fill(p.brand),
                            )
                            .clicked()
                        {
                            app.save_conn_from_modal();
                        }
                        if ui.button("取消").clicked() {
                            app.conn_form.open = false;
                        }
                    });
                });
            });
        if !open {
            app.conn_form.open = false;
        }
    }

    // MODAL 2: SQL Preview
    if app.sql_preview.open {
        let mut open = app.sql_preview.open;
        let title = app.sql_preview.title.clone();
        egui::Window::new(title)
            .open(&mut open)
            .collapsible(false)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .default_size([720.0, 460.0])
            .show(ctx, |ui| {
                if !app.sql_preview.meta.is_empty() {
                    ui.label(
                        RichText::new(&app.sql_preview.meta)
                            .size(11.5)
                            .color(p.text_muted),
                    );
                }
                ui.add_space(4.0);
                egui::ScrollArea::both().max_height(360.0).show(ui, |ui| {
                    let mut text = app.sql_preview.content.clone();
                    ui.add(
                        egui::TextEdit::multiline(&mut text)
                            .code_editor()
                            .desired_width(f32::INFINITY)
                            .interactive(false),
                    );
                });
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    if ui.button("复制全部内容").clicked() {
                        ctx.copy_text(app.sql_preview.content.clone());
                        app.push_toast(ToastKind::Success, "SQL 内容已复制到剪贴板");
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("关闭").clicked() {
                            app.sql_preview.open = false;
                        }
                    });
                });
            });
        if !open {
            app.sql_preview.open = false;
        }
    }

    // MODAL 3: High-Risk Operation Confirmation
    if let Some(confirm) = app.pending_confirm.clone() {
        let msg = match &confirm {
            PendingConfirm::DeleteConnection { name, .. } => {
                format!("确认永久删除数据库连接 [{name}] 及其加密凭据吗？")
            }
            PendingConfirm::StartHighRiskJob { description } => description.clone(),
            PendingConfirm::RadarKillPid { pid, .. } => {
                format!("高危操作：确认强制终止服务端会话 PID={pid} 吗？该操作将写入审计日志。")
            }
        };
        egui::Window::new("安全操作确认")
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .min_width(400.0)
            .show(ctx, |ui| {
                ui.label(msg);
                ui.add_space(12.0);
                ui.horizontal(|ui| {
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add(
                                egui::Button::new(
                                    RichText::new("确认执行").color(Color32::WHITE).strong(),
                                )
                                .fill(p.danger),
                            )
                            .clicked()
                        {
                            app.pending_confirm = None;
                            match confirm {
                                PendingConfirm::DeleteConnection { id, .. } => {
                                    if let Err(e) = app.store.delete_connection(&id) {
                                        app.push_toast(ToastKind::Error, format!("删除失败: {e}"));
                                    } else {
                                        app.refresh_connections();
                                        app.push_toast(ToastKind::Success, "连接已删除");
                                    }
                                }
                                PendingConfirm::StartHighRiskJob { .. } => {
                                    app.spawn_execute_job(ctx, true);
                                }
                                PendingConfirm::RadarKillPid { conn_id, pid } => {
                                    app.spawn_radar_cancel_pid(ctx, conn_id, pid, true);
                                }
                            }
                        }
                        if ui.button("取消").clicked() {
                            app.pending_confirm = None;
                        }
                    });
                });
            });
    }

    // Floating Toasts (top-right)
    if !app.toasts.is_empty() {
        egui::Area::new(egui::Id::new("toast_overlay"))
            .anchor(egui::Align2::RIGHT_TOP, [-14.0, 56.0])
            .interactable(false)
            .show(ctx, |ui| {
                for t in &app.toasts {
                    let (bg, fg) = match t.kind {
                        ToastKind::Success => (p.emerald, Color32::WHITE),
                        ToastKind::Warn => (p.amber, Color32::WHITE),
                        ToastKind::Error => (p.danger, Color32::WHITE),
                        ToastKind::Info => (p.brand, Color32::WHITE),
                    };
                    egui::Frame::new()
                        .fill(bg)
                        .corner_radius(egui::CornerRadius::same(6))
                        .inner_margin(egui::Margin::symmetric(12, 8))
                        .show(ui, |ui| {
                            ui.label(RichText::new(&t.message).color(fg).strong().size(12.5));
                        });
                    ui.add_space(4.0);
                }
            });
    }
}
