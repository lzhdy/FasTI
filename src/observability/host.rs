//! L4 HTTP 宿主事实适配。

use crate::host::{HostEvent, HostEventSink};
use crate::observability::{ErrorDetail, FactEvent, Observation, Source};

pub struct HostObservation {
    source: Source,
}

impl Observation {
    pub fn host(&self) -> HostObservation {
        HostObservation {
            source: self.source("host", new_host_instance()),
        }
    }
}

fn new_host_instance() -> String {
    super::new_operation_id("host")
}

impl HostEventSink for HostObservation {
    fn on_host_event(&self, event: HostEvent) {
        let parent = if event.operation_id == event.connection_id {
            None
        } else {
            Some(event.connection_id.clone())
        };
        let mut fact = FactEvent::new(event.kind, event.status)
            .operation(event.operation_id)
            .data("connection_id", event.connection_id)
            .data("method", event.method)
            .data("route", event.route)
            .data("http_status", event.http_status)
            .data("bytes", event.bytes)
            .data("request_id", event.request_id.clone());
        fact.parent_id = parent;
        fact.error = event.error.map(ErrorDetail::message);
        self.source.emit(fact);
    }
}
