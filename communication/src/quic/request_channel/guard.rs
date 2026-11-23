use super::super::QuicConnection;

pub(super) struct ExchangeGuard<'a> {
    connection: &'a QuicConnection,
    complete: bool,
}

impl<'a> ExchangeGuard<'a> {
    pub(super) fn new(connection: &'a QuicConnection) -> Self {
        Self {
            connection,
            complete: false,
        }
    }

    pub(super) fn complete(&mut self) {
        self.complete = true;
    }
}

impl Drop for ExchangeGuard<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.connection.abort_incomplete_exchange();
        }
    }
}
