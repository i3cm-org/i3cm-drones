//! The relative floor of the verdict (from the old importer, measured in the
//! workshop against transcriptions): a result whose words per page stay below
//! `factor` × the median words per page of the results seen so far is `poor`
//! rather than `ok`, so the next rung of the ladder gets the document. The
//! fixed thresholds of `mdplain` only catch what is (nearly) empty; this one
//! catches a page that has some text but much less than documents usually do.
//!
//! The median comes from `--median-wpp N` or, without it, from the last
//! [`WINDOW`] `ok` results of this drone, once there are [`MIN_SAMPLES`]; a
//! result is judged against the median before it joins the window, and only
//! results that stay `ok` join it.
//!
//! Only rungs with a successor use the floor (text layer → OCR → docling):
//! at the last rung a `poor` result would only lose the text.

/// Workers whose `poor` result goes on to a next rung of dms's ladder.
pub const HAS_NEXT_RUNG: &[&str] = &["textlayer", "ocrmypdf"];

use crate::worker::{Rendition, RenditionOutcome};
use i3cm_mdplain::Grade;
use std::collections::VecDeque;
use std::sync::Mutex;

pub const WINDOW: usize = 200;
pub const MIN_SAMPLES: usize = 30;
pub const DEFAULT_FACTOR: f64 = 0.333;

pub struct RelativeFloor {
    factor: f64,
    fixed: Option<f64>,
    seen: Mutex<VecDeque<f64>>,
}

/// Words (runs of letters or digits) per page of the plain text.
pub fn words_per_page(plain: &str, pages: u32) -> f64 {
    let words = plain.split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()).count();
    words as f64 / pages.max(1) as f64
}

fn median(xs: &VecDeque<f64>) -> f64 {
    let mut v: Vec<f64> = xs.iter().copied().collect();
    v.sort_by(|a, b| a.total_cmp(b));
    let n = v.len();
    if n % 2 == 1 { v[n / 2] } else { (v[n / 2 - 1] + v[n / 2]) / 2.0 }
}

impl RelativeFloor {
    /// `factor` 0 switches the floor off.
    pub fn new(factor: f64, fixed: Option<f64>) -> Self {
        RelativeFloor { factor, fixed, seen: Mutex::new(VecDeque::new()) }
    }

    /// Lowers an `ok` result to `poor` when it stays below the floor; every
    /// `ok` result feeds the running median first.
    pub fn apply(&self, r: &mut Rendition) {
        if self.factor <= 0.0 || r.outcome != RenditionOutcome::Ok {
            return;
        }
        let Some(pages) = r.verdict.as_ref().map(|v| v.pages) else { return };
        let wpp = words_per_page(&r.mdplain, pages);
        let med = {
            let mut seen = self.seen.lock().unwrap();
            let med = match self.fixed {
                Some(m) => Some(m),
                None if seen.len() >= MIN_SAMPLES => Some(median(&seen)),
                None => None,
            };
            // Only what stays ok joins the window: a run of thin results
            // must not pull the median down.
            if med.is_none_or(|m| wpp >= self.factor * m) {
                seen.push_back(wpp);
                if seen.len() > WINDOW {
                    seen.pop_front();
                }
            }
            med
        };
        let Some(med) = med else { return };
        let floor = self.factor * med;
        if wpp < floor {
            r.outcome = RenditionOutcome::Poor;
            if let Some(v) = r.verdict.as_mut() {
                v.grade = Grade::Poor;
            }
            let note = format!("{wpp:.0} words per page, below {:.3} x median {med:.0}", self.factor);
            r.note = if r.note.is_empty() { note } else { format!("{}; {note}", r.note) };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_mdplain::Thresholds;

    fn ok(words: usize, pages: u32) -> Rendition {
        let md = vec!["Wort"; words].join(" ");
        Rendition::from_md("t", "1", "ocr", md, pages, &Thresholds { min_chars_per_page: 0.0, max_replacement_ratio: 1.0, min_chars_total: 0 }, 1)
    }

    #[test]
    fn below_the_floor_is_poor_once_the_median_is_known() {
        let f = RelativeFloor::new(DEFAULT_FACTOR, None);
        for _ in 0..MIN_SAMPLES {
            let mut r = ok(300, 1);
            f.apply(&mut r);
            assert_eq!(r.outcome, RenditionOutcome::Ok);
        }
        let mut thin = ok(50, 1); // 30 seen: median 300, floor ~100
        f.apply(&mut thin);
        assert_eq!(thin.outcome, RenditionOutcome::Poor);
        assert!(thin.note.contains("below 0.333 x median 300"), "{}", thin.note);
        let mut fine = ok(250, 1);
        f.apply(&mut fine);
        assert_eq!(fine.outcome, RenditionOutcome::Ok);
    }

    #[test]
    fn a_fixed_median_applies_at_once_and_zero_switches_off() {
        let mut r = ok(40, 2);
        RelativeFloor::new(DEFAULT_FACTOR, Some(200.0)).apply(&mut r);
        assert_eq!(r.outcome, RenditionOutcome::Poor);
        let mut r = ok(40, 2);
        RelativeFloor::new(0.0, Some(200.0)).apply(&mut r);
        assert_eq!(r.outcome, RenditionOutcome::Ok);
    }
}
