//! Terminal progress for syncs.

use std::time::Duration;

use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use massive_core::sync::{Progress, SyncEvent};

pub struct BarProgress {
    _multi: MultiProgress,
    bytes: ProgressBar,
    files: ProgressBar,
}

impl BarProgress {
    pub fn new(total_bytes: u64, total_files: u64) -> Self {
        let multi = MultiProgress::new();
        let bytes = multi.add(ProgressBar::new(total_bytes));
        bytes.set_style(
            ProgressStyle::with_template("fetch   {bar:24.cyan/blue} {bytes:>9}/{total_bytes:<9} {binary_bytes_per_sec:>11} {eta:>4}")
                .unwrap()
                .progress_chars("=> "),
        );
        let files = multi.add(ProgressBar::new(total_files));
        files.set_style(
            ProgressStyle::with_template(
                "convert {bar:24.green/white} {pos:>5}/{len:<5} files {msg}",
            )
            .unwrap()
            .progress_chars("=> "),
        );
        bytes.enable_steady_tick(Duration::from_millis(200));
        Self { _multi: multi, bytes, files }
    }

    pub fn finish(&self) {
        self.bytes.finish();
        self.files.finish();
    }
}

impl Progress for BarProgress {
    fn event(&self, e: SyncEvent) {
        match e {
            SyncEvent::BytesDownloaded(n) => self.bytes.inc(n),
            SyncEvent::FileDone { date, .. } => {
                self.files.inc(1);
                self.files.set_message(date.to_string());
            }
            SyncEvent::FileFailed { date, error } => {
                self.files.inc(1);
                self.files.println(massive_core::format::wrap(
                    &format!("failed {date}: {error}"),
                    massive_core::format::WIDTH,
                    2,
                ));
            }
            SyncEvent::FileStarted { .. } => {}
        }
    }
}
