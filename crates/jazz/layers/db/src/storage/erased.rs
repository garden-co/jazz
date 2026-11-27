//! Type erasure for hosted statements returned from a non-generic Storage.
use super::{Backend, Cursor, SqlResult, Value};
#[async_trait::async_trait(?Send)]
pub(super) trait StatementBackend {
    async fn query(&self, sql: &str, params: &[Value]) -> SqlResult<Box<dyn Rows + '_>>;
    async fn execute(&self, sql: &str, params: &[Value]) -> SqlResult<usize>;
}

#[async_trait::async_trait(?Send)]
impl<B: Backend> StatementBackend for B {
    async fn query(&self, sql: &str, params: &[Value]) -> SqlResult<Box<dyn Rows + '_>> {
        Ok(Box::new(Backend::query(self, sql, params).await?))
    }
    async fn execute(&self, sql: &str, params: &[Value]) -> SqlResult<usize> {
        Backend::execute(self, sql, params).await
    }
}

// Statements returned to callers outlive the operation that prepared them.
// Only this general-purpose statement API needs to erase its returned cursor.
#[async_trait::async_trait(?Send)]
pub(super) trait Rows {
    async fn next(&mut self) -> SqlResult<Option<&[Value]>>;
    fn columns(&self) -> &[String];
}

#[async_trait::async_trait(?Send)]
impl<C: Cursor> Rows for C {
    async fn next(&mut self) -> SqlResult<Option<&[Value]>> {
        Cursor::next(self).await
    }
    fn columns(&self) -> &[String] {
        Cursor::columns(self)
    }
}

impl Cursor for Box<dyn Rows + '_> {
    async fn next(&mut self) -> SqlResult<Option<&[Value]>> {
        (**self).next().await
    }
    fn columns(&self) -> &[String] {
        (**self).columns()
    }
}
