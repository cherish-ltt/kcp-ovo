//! KCP双向队列实现

use std::collections::VecDeque;

use super::segment::Segment;

/// KCP双向队列（对应 IQUEUEHEAD）
#[derive(Debug, Clone)]
pub struct KcpDeque {
    inner: VecDeque<Segment>,
    pub(crate) dirty: bool,
}

impl KcpDeque {
    /// 创建新的空队列
    ///
    /// ```ignore
    /// use kcp_ovo::queue::deque::KcpDeque;
    /// let deque = KcpDeque::new();
    /// assert!(deque.is_empty());
    /// ```
    #[inline]
    pub fn new() -> Self {
        Self { inner: VecDeque::new(), dirty: false }
    }

    /// 在队尾添加元素
    ///
    /// ```ignore
    /// use kcp_ovo::queue::{deque::KcpDeque, segment::Segment};
    /// let mut deque = KcpDeque::new();
    /// deque.push_back(Segment::new(vec![1, 2, 3]));
    /// ```
    #[inline]
    pub fn push_back(&mut self, seg: Segment) {
        self.dirty = true;
        self.inner.push_back(seg);
    }

    #[inline]
    pub fn push_front(&mut self, seg: Segment) {
        self.dirty = true;
        self.inner.push_front(seg);
    }

    /// 从队头移除元素
    ///
    /// ```ignore
    /// use kcp_ovo::queue::{deque::KcpDeque, segment::Segment};
    /// let mut deque = KcpDeque::new();
    /// deque.pop_front();
    /// ```
    #[inline]
    pub fn pop_front(&mut self) -> Option<Segment> {
        self.dirty = true;
        self.inner.pop_front()
    }

    #[inline]
    pub fn pop_back(&mut self) -> Option<Segment> {
        self.dirty = true;
        self.inner.pop_back()
    }

    #[inline]
    pub fn front(&self) -> Option<&Segment> {
        self.inner.front()
    }

    #[inline]
    pub fn front_mut(&mut self) -> Option<&mut Segment> {
        self.dirty = true;
        self.inner.front_mut()
    }

    #[inline]
    pub fn back(&self) -> Option<&Segment> {
        self.inner.back()
    }

    #[inline]
    pub fn back_mut(&mut self) -> Option<&mut Segment> {
        self.dirty = true;
        self.inner.back_mut()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    #[inline]
    pub fn clear(&mut self) {
        self.dirty = true;
        self.inner.clear();
    }

    #[inline]
    pub fn iter(&self) -> std::collections::vec_deque::Iter<'_, Segment> {
        self.inner.iter()
    }

    #[inline]
    pub fn iter_mut(&mut self) -> std::collections::vec_deque::IterMut<'_, Segment> {
        self.dirty = true;
        self.inner.iter_mut()
    }

    #[inline]
    pub fn get_mut(&mut self, index: usize) -> Option<&mut Segment> {
        self.dirty = true;
        self.inner.get_mut(index)
    }

    #[inline]
    pub(crate) fn get(&self, index: usize) -> Option<&Segment> {
        self.inner.get(index)
    }

    #[inline]
    pub(crate) fn get_mut_clean(&mut self, index: usize) -> Option<&mut Segment> {
        self.inner.get_mut(index)
    }

    #[inline]
    pub(crate) fn push_back_clean(&mut self, seg: Segment) {
        self.inner.push_back(seg);
    }

    #[inline]
    pub(crate) fn pop_front_clean(&mut self) -> Option<Segment> {
        self.inner.pop_front()
    }

    #[inline]
    pub(crate) fn insert_clean(&mut self, index: usize, seg: Segment) {
        self.inner.insert(index, seg);
    }

    #[inline]
    pub(crate) fn reserve(&mut self, additional: usize) {
        self.inner.reserve(additional);
    }

    #[inline]
    pub fn retain<F>(&mut self, f: F)
    where
        F: FnMut(&Segment) -> bool,
    {
        self.dirty = true;
        self.inner.retain(f);
    }
}

impl Default for KcpDeque {
    fn default() -> Self {
        Self::new()
    }
}

impl IntoIterator for KcpDeque {
    type Item = Segment;
    type IntoIter = std::collections::vec_deque::IntoIter<Segment>;

    fn into_iter(self) -> Self::IntoIter {
        self.inner.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::helper::KcpPacket;

    fn seg(payload: &[u8]) -> Segment {
        let mut raw = vec![0, 0, 0, 1, 81, 0, 0, 1];
        raw.extend_from_slice(&[0; 16]);
        raw.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        raw.extend_from_slice(payload);
        Segment::new(KcpPacket::from_bytes(&mut raw.as_slice()).unwrap())
    }

    #[test]
    fn test_deque_new() {
        let deque = KcpDeque::new();
        assert!(deque.is_empty());
    }

    #[test]
    fn test_push_back_pop_front() {
        let mut deque = KcpDeque::new();
        deque.push_back(seg(&[1, 2, 3]));
        deque.push_back(seg(&[4, 5, 6]));
        assert_eq!(deque.len(), 2);
        assert_eq!(deque.pop_front().unwrap().get_data(), &[1, 2, 3]);
        assert_eq!(deque.len(), 1);
    }

    #[test]
    fn test_push_front_pop_back() {
        let mut deque = KcpDeque::new();
        deque.push_front(seg(&[1, 2, 3]));
        assert_eq!(deque.pop_back().unwrap().get_data(), &[1, 2, 3]);
    }

    #[test]
    fn test_front_back() {
        let mut deque = KcpDeque::new();
        deque.push_back(seg(&[1, 2, 3]));
        deque.push_back(seg(&[4, 5, 6]));
        assert_eq!(deque.front().unwrap().get_data(), &[1, 2, 3]);
        assert_eq!(deque.back().unwrap().get_data(), &[4, 5, 6]);
    }

    #[test]
    fn test_clear() {
        let mut deque = KcpDeque::new();
        deque.push_back(seg(&[1, 2, 3]));
        deque.push_back(seg(&[4, 5, 6]));
        deque.clear();
        assert!(deque.is_empty());
    }

    #[test]
    fn test_iter() {
        let mut deque = KcpDeque::new();
        for _ in 0..3 {
            deque.push_back(seg(&[1, 2, 3]));
        }
        assert_eq!(deque.iter().filter(|s| s.get_data().len() == 3).count(), 3);
    }
}
