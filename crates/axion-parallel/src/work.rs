//! Deterministic work splitting independent of worker count.

use std::ops::Range;

/// One contiguous, ordered slice of input work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkChunk {
    pub index: usize,
    pub start: usize,
    pub end: usize,
}

impl WorkChunk {
    pub fn len(&self) -> usize {
        self.end - self.start
    }

    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }

    pub fn range(&self) -> Range<usize> {
        self.start..self.end
    }

    pub fn slice<'a, T>(&self, data: &'a [T]) -> &'a [T] {
        &data[self.start..self.end]
    }
}

/// Stable chunk plan over `0..total`, sliced at multiples of `chunk_size`.
///
/// The plan depends only on `total` and `chunk_size`, never on thread count, so the
/// same chunk boundaries are used for 1, 2, 4, 8, ... workers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkPlan {
    total: usize,
    chunk_size: usize,
    chunks: Vec<WorkChunk>,
}

impl WorkPlan {
    pub fn new(total: usize, chunk_size: usize) -> Self {
        let chunk_size = chunk_size.max(1);
        let mut chunks = Vec::new();
        let mut start = 0usize;
        while start < total {
            let remaining = total - start;
            let len = remaining.min(chunk_size);
            let end = start + len;
            chunks.push(WorkChunk {
                index: chunks.len(),
                start,
                end,
            });
            start = end;
        }
        Self {
            total,
            chunk_size,
            chunks,
        }
    }

    pub fn chunks(&self) -> &[WorkChunk] {
        &self.chunks
    }

    pub fn total(&self) -> usize {
        self.total
    }

    pub fn chunk_size(&self) -> usize {
        self.chunk_size
    }

    pub fn len(&self) -> usize {
        self.chunks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, WorkChunk> {
        self.chunks.iter()
    }
}

impl<'a> IntoIterator for &'a WorkPlan {
    type Item = &'a WorkChunk;
    type IntoIter = std::slice::Iter<'a, WorkChunk>;

    fn into_iter(self) -> Self::IntoIter {
        self.chunks.iter()
    }
}

/// Convenience constructor for [`WorkPlan`].
pub fn split_work(total: usize, chunk_size: usize) -> WorkPlan {
    WorkPlan::new(total, chunk_size)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_are_stable_and_handle_non_divisible_lengths() {
        let plan = WorkPlan::new(10, 3);
        let expected = vec![(0, 0, 3), (1, 3, 6), (2, 6, 9), (3, 9, 10)];
        let actual: Vec<_> = plan.iter().map(|c| (c.index, c.start, c.end)).collect();
        assert_eq!(actual, expected);
        assert_eq!(plan.total(), 10);
        assert_eq!(plan.chunk_size(), 3);
        assert_eq!(plan.len(), 4);
        assert_eq!(plan.chunks().iter().map(WorkChunk::len).sum::<usize>(), 10);
    }

    #[test]
    fn edge_plans_are_empty_or_single_chunk() {
        assert!(WorkPlan::new(0, 4).is_empty());
        let plan = WorkPlan::new(5, 0);
        assert_eq!(plan.chunk_size(), 1);
        assert_eq!(plan.len(), 5);
        let plan = WorkPlan::new(5, 100);
        assert_eq!(plan.len(), 1);
        assert_eq!(
            plan.chunks()[0],
            WorkChunk {
                index: 0,
                start: 0,
                end: 5
            }
        );
    }
}
