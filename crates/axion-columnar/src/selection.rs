//! Dense 64-bit selection bitmaps used as vectorized predicates and masks.

use axion_hal::{IoError, IoResult};

/// Fixed-length bitmap over row positions (bit `i` = row `i` selected).
///
/// Padding bits past `len` are always kept zero so word-wise boolean operations
/// are safe without post-masking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectionBitmap {
    len: usize,
    words: Vec<u64>,
}

impl SelectionBitmap {
    pub fn new_none(len: usize) -> Self {
        Self {
            len,
            words: vec![0; len.div_ceil(64)],
        }
    }

    pub fn new_all(len: usize) -> Self {
        let mut bitmap = Self {
            len,
            words: vec![u64::MAX; len.div_ceil(64)],
        };
        bitmap.mask_tail();
        bitmap
    }

    pub fn from_indices(len: usize, rows: &[usize]) -> IoResult<Self> {
        let mut bitmap = Self::new_none(len);
        for &row in rows {
            if row >= len {
                return Err(IoError::InvalidInput(format!(
                    "selection row {row} out of bounds for batch of {len} rows"
                )));
            }
            bitmap.set(row, true);
        }
        Ok(bitmap)
    }

    fn mask_tail(&mut self) {
        let rem = self.len % 64;
        if rem != 0 {
            if let Some(last) = self.words.last_mut() {
                *last &= (1u64 << rem) - 1;
            }
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn get(&self, row: usize) -> bool {
        assert!(row < self.len, "SelectionBitmap index out of bounds");
        (self.words[row / 64] >> (row % 64)) & 1 != 0
    }

    pub fn set(&mut self, row: usize, selected: bool) {
        assert!(row < self.len, "SelectionBitmap index out of bounds");
        let word = &mut self.words[row / 64];
        let mask = 1u64 << (row % 64);
        if selected {
            *word |= mask;
        } else {
            *word &= !mask;
        }
    }

    pub fn set_all(&mut self) {
        self.words.fill(u64::MAX);
        self.mask_tail();
    }

    pub fn clear(&mut self) {
        self.words.fill(0);
    }

    pub fn count(&self) -> usize {
        self.words.iter().map(|w| w.count_ones() as usize).sum()
    }

    pub fn is_all_set(&self) -> bool {
        self.count() == self.len
    }

    pub fn and_assign(&mut self, other: &Self) {
        assert_eq!(self.len, other.len, "SelectionBitmap length mismatch");
        for (a, b) in self.words.iter_mut().zip(&other.words) {
            *a &= *b;
        }
    }

    pub fn or_assign(&mut self, other: &Self) {
        assert_eq!(self.len, other.len, "SelectionBitmap length mismatch");
        for (a, b) in self.words.iter_mut().zip(&other.words) {
            *a |= *b;
        }
    }

    pub fn complement(&self) -> Self {
        let mut out = Self {
            len: self.len,
            words: self.words.iter().map(|w| !w).collect(),
        };
        out.mask_tail();
        out
    }

    /// Returns selected row indices in ascending order.
    pub fn indices(&self) -> Vec<usize> {
        let mut out = Vec::with_capacity(self.count());
        for (word_idx, &word) in self.words.iter().enumerate() {
            let mut w = word;
            while w != 0 {
                let bit = w.trailing_zeros() as usize;
                out.push(word_idx * 64 + bit);
                w &= w - 1;
            }
        }
        out
    }

    pub fn words(&self) -> &[u64] {
        &self.words
    }
}
