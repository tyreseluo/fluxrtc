use serde_json::{json, Value};
use std::{
    fs::{create_dir_all, File},
    io::Write,
    path::{Path, PathBuf},
};
pub struct Report {
    out: PathBuf,
    rows: File,
    serial: u64,
    pub round: usize,
}
impl Report {
    pub fn new(path: &Path) -> Self {
        create_dir_all(path.join("histograms")).unwrap();
        Self {
            out: path.to_owned(),
            rows: File::create(path.join("runs.jsonl")).unwrap(),
            serial: 0,
            round: 0,
        }
    }
    pub fn row(&mut self, suite: &str, engine: &str, mut v: Value, mut nanos: Vec<u64>) {
        self.serial += 1;
        v["suite"] = json!(suite);
        v["engine"] = json!(engine);
        v["round"] = json!(self.round);
        v["status"] = json!(if suite.starts_with('D') {
            "simulated"
        } else {
            "measured"
        });
        if !nanos.is_empty() {
            nanos.sort_unstable();
            let file = format!("histograms/{}.ns.json", self.serial);
            serde_json::to_writer(
                std::io::BufWriter::new(File::create(self.out.join(&file)).unwrap()),
                &nanos,
            )
            .unwrap();
            v["histogram"] = json!(file);
            v["samples"] = json!(nanos.len());
            for (name, p) in [
                ("p50_us", 500),
                ("p95_us", 950),
                ("p99_us", 990),
                ("p999_us", 999),
            ] {
                v[name] = json!(nanos[(p * nanos.len()).div_ceil(1000) - 1] as f64 / 1000.);
            }
        }
        writeln!(self.rows, "{v}").unwrap();
    }
}
