//! Where requests from other processes come in.
//!
//! Paneru publishes a Mach service under a well-known name; the CLI, the
//! loadable Lua module and anything else that wants to drive the window manager
//! connect to that name and send it a [`Request`]. Each one is turned into an
//! [`Event`] for the world, and the ones that expect an answer carry a reply
//! channel the answering system fills in.

use crate::types::wire::{self, Delivery, Reply as MachReply, Request, service_name};
use bevy::tasks::{IoTaskPool, TaskPool};
use futures_lite::StreamExt;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tracing::{error, warn};

use crate::errors::Result;
use crate::events::{Event, EventSender, Reply};

/// `CommandReader` owns the service port and feeds what arrives on it into the
/// world.
pub struct CommandReader {
    events: EventSender,
}

impl CommandReader {
    /// Creates a new `CommandReader`.
    ///
    /// # Arguments
    ///
    /// * `events` - An `EventSender` to dispatch received requests on.
    #[must_use]
    pub fn new(events: EventSender) -> Self {
        CommandReader { events }
    }

    /// Claims the service name and starts serving it on a thread of its own.
    ///
    /// # Errors
    ///
    /// Returns an error if another Paneru daemon already owns the name.
    pub fn start(self) -> Result<()> {
        let receiver = wire::bind::<Request>(&service_name()).map_err(|err| {
            let message = wire::bind_error_message(&err);
            error!("cannot register Mach service: {message}");
            match err {
                wire::Error::Mach(wire::BOOTSTRAP_NOT_PRIVILEGED) => {
                    crate::errors::Error::PermissionDenied(message)
                }
                _ => crate::errors::Error::Generic(message),
            }
        })?;

        thread::spawn(move || {
            // Parks this one thread for the process lifetime; each request is
            // handed to the IO pool rather than served inline.
            futures_lite::future::block_on(async move {
                let mut requests = std::pin::pin!(receiver);
                while let Some(delivery) = requests.next().await {
                    match delivery {
                        Ok(delivery) => self.dispatch(delivery),
                        // A request that fails to decode is a bad client, not a
                        // reason to stop serving.
                        Err(err) => warn!("reading request: {err}"),
                    }
                }
            });
        });

        Ok(())
    }

    /// Turns one request into an event, and arranges for its answer.
    fn dispatch(&self, delivery: Delivery<Request>) {
        let events = self.events.clone();
        let Delivery {
            value,
            reply,
            subscriber,
        } = delivery;

        match value {
            // Fire-and-forget: no reply is sent for this request.
            Request::Command(command) => {
                send(&events, Event::Command { command });
            }
            Request::WindowSetApply(ops) => {
                send(
                    &events,
                    Event::Command {
                        command: crate::commands::Command::Layout(ops),
                    },
                );
            }

            Request::Apply(ops) => {
                answer(events, reply, "layout batch", move |respond_to| {
                    Event::Apply { ops, respond_to }
                });
            }

            Request::AwaitLayout => {
                answer(events, reply, "layout wait", |respond_to| {
                    Event::AwaitLayout { respond_to }
                });
            }
            Request::Query(kind) => {
                answer(events, reply, "state query", move |respond_to| {
                    Event::StateQuery { kind, respond_to }
                });
            }
            Request::WindowSet => {
                answer(events, reply, "window set query", |respond_to| {
                    Event::WindowSetQuery { respond_to }
                });
            }
            Request::ScriptState(request) => {
                answer(events, reply, "script state request", move |respond_to| {
                    Event::ScriptState {
                        request,
                        respond_to,
                    }
                });
            }

            Request::HoldKeys(millis) => {
                crate::platform::input::hold_keys(hold_span(millis));
            }

            Request::InstantMoves(millis) => {
                send(&events, Event::InstantMoves(hold_span(millis)));
            }

            Request::Swipe {
                delta,
                fingers,
                fresh,
                velocity,
                decay,
            } => dispatch_swipe(&events, delta, fingers, fresh, velocity, decay),

            Request::Subscribe => {
                if let Some(subscriber) = subscriber {
                    send(
                        &events,
                        Event::StateSubscribe {
                            subscriber: Arc::new(subscriber),
                        },
                    );
                } else {
                    // No channel to push events to; the sender built the
                    // request by hand and got it wrong.
                    warn!("subscribe request carried no event channel");
                }
            }
        }
    }
}

/// The longest a client's hold lasts unless renewed, so that a client which
/// asks for a long one and dies doesn't leave it in place.
const MAX_HOLD: Duration = Duration::from_secs(10);

fn hold_span(millis: u32) -> Duration {
    Duration::from_millis(millis.into()).min(MAX_HOLD)
}

/// Sends an event that expects no answer.
fn send(events: &EventSender, event: Event) {
    _ = events
        .send(event)
        .inspect_err(|err| error!("sending event: {err}"));
}

/// Sends a request-carrying event to the world and answers the client with
/// whatever comes back. `what` only names the request in the log.
///
/// The wait runs on the IO pool, not the receive loop, so a slow client blocks
/// only itself. There is no timeout: the reply sender travels inside the
/// event, so if the world never answers, the event is dropped, the channel
/// closes, and `recv` resolves anyway.
fn answer(
    events: EventSender,
    reply: Option<MachReply>,
    what: &'static str,
    request: impl FnOnce(Reply) -> Event + Send + 'static,
) {
    let Some(reply) = reply else {
        warn!("{what} arrived without a reply channel");
        return;
    };

    let (tx, rx) = async_channel::bounded(1);
    if events
        .send(request(tx))
        .inspect_err(|err| error!("sending {what}: {err}"))
        .is_err()
    {
        return;
    }

    // `get_or_init`, not `get`: the reader starts before the Bevy app is built,
    // so an early client would otherwise find no pool at all and panic.
    IoTaskPool::get_or_init(TaskPool::default)
        .spawn(async move {
            match rx.recv().await {
                Ok(response) => {
                    if let Err(err) = reply.send(&response) {
                        // A client that stopped waiting is normal — an
                        // interrupted `paneru query` does exactly this.
                        warn!("answering {what}: {err}");
                    }
                }
                Err(err) => error!("waiting for {what} response: {err}"),
            }
        })
        .detach();
}

fn dispatch_swipe(
    events: &EventSender,
    delta: f64,
    fingers: u8,
    fresh: bool,
    velocity: Option<f64>,
    decay: Option<f64>,
) {
    // A step that isn't a finite number, or a decay without velocity, would
    // leave the strip nowhere or drop the decay silently.
    if !delta.is_finite()
        || velocity.is_some_and(|v| !v.is_finite())
        || decay.is_some_and(|d| !(d.is_finite() && d > 0.0))
        || (velocity.is_none() && decay.is_some())
    {
        warn!(
            "a client's swipe step {delta}, velocity {velocity:?} or decay {decay:?} is invalid: dropped"
        );
        return;
    }
    if fresh {
        send(events, Event::TouchpadDown);
    }
    let fingers = fingers.into();
    send(
        events,
        match velocity {
            Some(velocity) => Event::SwipeWithVelocity {
                delta,
                fingers,
                velocity,
                decay,
            },
            // Only paging reads the travel, which a client's step doesn't carry.
            None => Event::Swipe {
                elapsed_secs: None,
                delta,
                fingers,
                distance_cm: 0.0,
            },
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hold_is_capped() {
        assert_eq!(hold_span(0), Duration::ZERO);
        assert_eq!(hold_span(600), Duration::from_millis(600));
        assert_eq!(hold_span(u32::MAX), MAX_HOLD);
    }

    #[test]
    fn dispatch_swipe_rejects_invalid_numbers_and_orphan_decay() {
        let (sender, events) = EventSender::new();
        for (delta, velocity, decay) in [
            (f64::NAN, None, None),
            (f64::INFINITY, None, None),
            (0.0, Some(f64::NAN), None),
            (0.0, Some(1.0), Some(0.0)),
            (0.0, Some(1.0), Some(-1.0)),
            (0.0, Some(1.0), Some(f64::INFINITY)),
            (0.0, None, Some(2.0)),
        ] {
            dispatch_swipe(&sender, delta, 3, false, velocity, decay);
            assert!(
                events.try_recv().is_err(),
                "expected drop for delta={delta}, velocity={velocity:?}, decay={decay:?}"
            );
        }

        dispatch_swipe(&sender, -0.1, 3, true, Some(-1.5), Some(3.0));
        assert!(matches!(events.try_recv(), Ok(Event::TouchpadDown)));
        assert!(matches!(
            events.try_recv(),
            Ok(Event::SwipeWithVelocity {
                delta,
                fingers: 3,
                velocity,
                decay: Some(d),
            }) if (delta + 0.1).abs() < f64::EPSILON
                && (velocity + 1.5).abs() < f64::EPSILON
                && (d - 3.0).abs() < f64::EPSILON
        ));
    }
}
