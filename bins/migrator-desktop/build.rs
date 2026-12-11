fn main() {
    #[cfg(target_os = "windows")]
    {
        let mut res = winresource::WindowsResource::new();
        res.set_icon("icons/icon.ico");
        res.set("ProductName", "Hetero DB Migrator");
        res.set(
            "FileDescription",
            "Hetero DB Migrator - Pure Rust Native Heterogeneous Database Workbench",
        );
        if let Err(e) = res.compile() {
            println!("cargo:warning=winresource compile skipped: {e}");
        }
    }
}
