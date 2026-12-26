use super::*;

const PAGE_SIZE: usize = 64;

/// Both bounds are physical bytes. A decoded ID cannot resume a token walk.
struct PhysicalCursor<'a> {
    prefix: &'a [u8],
    start: Key,
}

impl PhysicalCursor<'_> {
    fn page(
        &mut self,
        size: usize,
        scan: impl FnOnce(&[u8], &[u8], usize) -> Result<Vec<(Key, Value)>, Error>,
    ) -> Result<Vec<(Key, Value)>, Error> {
        let rows = scan(self.prefix, &self.start, size)?;
        if let Some((last, _)) = rows.last() {
            // The backend start is inclusive. Appending zero excludes just
            // this key, including when the next key extends it.
            self.start.clone_from(last);
            self.start.push(0);
        }
        Ok(rows)
    }
}

impl Authority {
    pub(super) fn visit_physical_rows(
        &self,
        store: &FixtureStore,
        prefix: &[u8],
        mut visit: impl FnMut(Key, Value) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let mut cursor = PhysicalCursor {
            prefix,
            start: prefix.to_vec(),
        };
        loop {
            let page = cursor.page(PAGE_SIZE, |root, from, size| {
                store.scan(root, from, size, |key| self.address(key))
            })?;
            let done = page.len() < PAGE_SIZE;
            for (physical, clear) in page {
                // scan authenticates the same envelope that checked_row
                // reads individually. Both use the same token/ID checks.
                let (key, value) = self.decode_row(&physical, clear)?;
                visit(key, value)?;
            }
            if done {
                return Ok(());
            }
        }
    }

    pub(super) fn logical_page(
        &self,
        store: &FixtureStore,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, Error> {
        // Only the family tag is guaranteed to survive an arbitrary partial
        // logical prefix. Finding even one minimum may require the whole family.
        let tag = prefix.first().map_or(&[][..], std::slice::from_ref);
        let mut selected = BTreeMap::new();
        self.visit_physical_rows(store, tag, |key, value| {
            if key != CHECK && key.starts_with(prefix) && key.as_slice() >= start {
                self.validate_companion(store, &key, &value)?;
                selected.insert(key, value);
                if selected.len() > limit {
                    selected.pop_last();
                }
            }
            Ok(())
        })?;
        Ok(selected.into_iter().collect())
    }
}

#[cfg(test)]
mod tests;
