//! Unified catalog consumer.
//!
//! Subscribes to whichever catalog track ([`hang`] or [`msf`]) the broadcast
//! advertises and yields [`Catalog<E>`](super::hang::Catalog) snapshots, each with the timestamp
//! it takes effect at, so callers and exporters only deal with one shape.

use std::task::{Poll, ready};
use std::time::Duration;

use super::hang::{Catalog, CatalogExt};
use super::{CatalogFormat, Stream};

/// A catalog stream sourced from a [`moq_net::broadcast::Consumer`].
///
/// Both encodings emit [`Catalog<E>`](super::hang::Catalog), extension included:
/// MSF carries the same root sections as the hang catalog. Wrap with
/// [`Select`](super::Select) to narrow the rendition set before handing the
/// stream to an exporter.
///
/// Reaching EOF releases the subscription and decoder while retaining its format.
///
/// Drive it through the [`Stream`] trait; [`format`](Self::format) tells which encoding it reads,
/// while its ended state stays private.
///
/// ```compile_fail
/// use moq_mux::catalog::{CatalogFormat, Consumer};
/// let consumer = Consumer::<()>::Closed(CatalogFormat::Hang);
/// ```
pub struct Consumer<E: CatalogExt = ()> {
	inner: State<E>,
}

#[allow(
	clippy::large_enum_variant,
	reason = "one per catalog subscription, and the live variant is the working state; it is only large when a workspace build unifies extra features"
)]
enum State<E: CatalogExt> {
	Hang(super::hang::Consumer<E>),
	Msf(super::msf::Consumer<E>),
	/// Reading MSF because hang was refused, while hang is asked again: see
	/// [`Subscribing::hang_or_msf`]. Holds both subscriptions only while a retried hang
	/// subscription is pending.
	Fallback {
		msf: super::msf::Consumer<E>,
		hang: Retry<E>,
		/// Why the last MSF catalog could not be read, until one can be.
		unreadable: Option<crate::Error>,
	},
	/// The MSF track ended or failed while hang is still asked for: nothing is read until a
	/// retried hang track yields a catalog or the broadcast closes. See
	/// [`Subscribing::hang_or_msf`].
	Awaiting {
		hang: Retry<E>,
		/// How the MSF track ended, which the stream ends with once the broadcast closes.
		ended: Result<(), crate::Error>,
		/// Why the last MSF catalog could not be read, if no later one could.
		unreadable: Option<crate::Error>,
	},
	/// Switched to hang before MSF answered: its first snapshot is the next one read.
	Primed {
		hang: super::hang::Consumer<E>,
		first: Box<moq_json::Timed<Catalog<E>>>,
	},
	Closed(CatalogFormat),
}

impl<E: CatalogExt> Consumer<E> {
	pub(crate) fn mpeg2ts(&self) -> &[moq_msf::Track] {
		match &self.inner {
			State::Msf(consumer) | State::Fallback { msf: consumer, .. } => consumer.mpeg2ts(),
			_ => &[],
		}
	}

	/// Why the last MSF catalog could not be read, while a consumer from
	/// [`Subscribing::hang_or_msf`] reads MSF and no later MSF catalog could be. Such a catalog is
	/// skipped rather than ending the stream, so this is how a reader can tell it. Skipping one
	/// does not wake the reader: it sees this change when it next polls.
	pub fn unreadable(&self) -> Option<&crate::Error> {
		match &self.inner {
			State::Fallback { unreadable, .. } | State::Awaiting { unreadable, .. } => unreadable.as_ref(),
			_ => None,
		}
	}

	/// The encoding read now: the one the last snapshot came from, and after the end, the one it
	/// ended in. A consumer from [`Subscribing::hang_or_msf`] reads [`CatalogFormat::Msf`] until
	/// it switches to [`CatalogFormat::Hang`].
	pub fn format(&self) -> CatalogFormat {
		match &self.inner {
			State::Hang(_) | State::Primed { .. } => CatalogFormat::Hang,
			State::Msf(_) | State::Fallback { .. } | State::Awaiting { .. } => CatalogFormat::Msf,
			State::Closed(format) => *format,
		}
	}

	/// Subscribe to the catalog track advertised by `format`.
	#[cfg(feature = "async")]
	pub async fn new(broadcast: &moq_net::broadcast::Consumer, format: CatalogFormat) -> Result<Self, crate::Error> {
		let mut subscribing = Subscribing::new(broadcast, format);
		kio::wait(|waiter| subscribing.poll_ok(waiter)).await
	}
}

/// How soon a broadcast read from MSF is asked for its hang catalog again, at first and at most.
/// A hang catalog that shows up late does so within seconds of the publisher starting, which
/// the doubling covers; past that, a broadcast that only has MSF is asked every five minutes.
const HANG_RETRY_MIN: Duration = Duration::from_secs(1);
const HANG_RETRY_MAX: Duration = Duration::from_secs(300);
/// The most a retry waits while MSF has shown no catalog: before it answers, before its first
/// readable catalog, and once it ended or failed. There is nothing to serve meanwhile.
const HANG_RETRY_IDLE_MAX: Duration = Duration::from_secs(5);

/// A catalog subscription awaiting its track: [`Consumer::new`] for a caller that polls.
pub struct Subscribing<E: CatalogExt> {
	pending: Pending<E>,
	skip_unsupported_text: bool,
}

enum Pending<E: CatalogExt> {
	/// The hang consumer subscribes itself and resolves on that subscription, so a refused
	/// catalog fails here as it does for MSF.
	Hang(Box<super::hang::Consumer<E>>),
	Msf(moq_net::track::Subscribing),
	/// Both asked at once; see [`Subscribing::hang_or_msf`].
	Either(Box<Either<E>>),
	Failed(crate::Error),
	/// Resolved: the consumer was handed out.
	Done,
}

/// Both catalogs asked at once, until one of them resolves the subscription.
enum Either<E: CatalogExt> {
	/// Hang has not answered; an MSF answer is kept until it does.
	Asking {
		broadcast: moq_net::broadcast::Consumer,
		hang: Box<super::hang::Consumer<E>>,
		msf: Answer,
	},
	/// Hang was refused while MSF has not answered yet: hang is asked again meanwhile.
	Refused {
		error: crate::Error,
		retry: Box<Retry<E>>,
		msf: moq_net::track::Subscribing,
	},
}

/// The MSF subscription of [`Either::Asking`].
enum Answer {
	Asking(moq_net::track::Subscribing),
	Ready(Box<moq_net::track::Subscriber>),
	Refused,
}

impl<E: CatalogExt> Subscribing<E> {
	/// Subscribe to the catalog track advertised by `format`.
	pub fn new(broadcast: &moq_net::broadcast::Consumer, format: CatalogFormat) -> Self {
		match broadcast.track(format.track()) {
			Ok(track) => Self::track(track, format),
			Err(err) => Self::failed(err.into()),
		}
	}

	/// Subscribe to the broadcast's hang catalog, or to its MSF catalog when hang is refused.
	///
	/// Both are asked at once, so a broadcast with only MSF costs no extra round trip. Hang wins
	/// whenever it answers. Once it is refused, the subscription resolves to whatever MSF
	/// answers, and fails with hang's refusal if MSF is refused too. While MSF has not answered,
	/// hang is asked again as below, and a retry that yields a catalog first resolves to hang.
	///
	/// A consumer reading MSF keeps asking for hang, after 1 s and then twice as long after each
	/// refusal: a refusal may only mean the hang catalog did not exist yet. The wait grows to
	/// five minutes once MSF has shown a catalog, and stays at most five seconds while it has
	/// not, since there is nothing to serve. Each wait is cut by up to half at random, so readers
	/// refused together do not ask again together. It switches once a retried hang track yields its
	/// first catalog, which is then its next one, with the sections MSF does not carry, such as
	/// `sync` and `include`. A retry that fails or ends without a catalog leaves MSF in charge.
	///
	/// While hang may still come, MSF problems do not end the stream: an MSF catalog that cannot
	/// be read is skipped with a warning, and an MSF track that ends or fails leaves the consumer
	/// waiting for hang, yielding nothing, until the broadcast closes. The stream then ends as the
	/// MSF track did: cleanly, or with its failure, as when the publisher was lost. After the
	/// switch the consumer reads only hang, as one from [`Self::new`] would.
	pub fn hang_or_msf(broadcast: &moq_net::broadcast::Consumer) -> Self {
		// Hang is asked first.
		let hang = broadcast
			.track(CatalogFormat::Hang.track())
			.map(|track| Box::new(super::hang::Consumer::new(track)));
		let msf = match broadcast.track(CatalogFormat::Msf.track()) {
			Ok(track) => Answer::Asking(track.subscribe(None).into_inner()),
			Err(_) => Answer::Refused,
		};
		let either = match hang {
			Ok(hang) => Either::Asking {
				broadcast: broadcast.clone(),
				hang,
				msf,
			},
			Err(err) => match msf {
				Answer::Asking(msf) => Either::Refused {
					error: err.into(),
					retry: Box::new(Retry::new(broadcast.clone())),
					msf,
				},
				_ => return Self::failed(err.into()),
			},
		};
		Self {
			pending: Pending::Either(Box::new(either)),
			skip_unsupported_text: false,
		}
	}

	fn failed(err: crate::Error) -> Self {
		Self {
			pending: Pending::Failed(err),
			skip_unsupported_text: false,
		}
	}

	/// Whether to leave out a text track of an MSF catalog whose packaging cannot be carried,
	/// with a warning, where the default fails the catalog. For a reader that does nothing with
	/// text: one that passes text on must not lose it silently.
	pub fn skip_unsupported_text(mut self, skip: bool) -> Self {
		self.skip_unsupported_text = skip;
		self
	}

	/// Subscribe to `track`, the catalog track `format` names.
	fn track(track: moq_net::track::Consumer, format: CatalogFormat) -> Self {
		let pending = match format {
			CatalogFormat::Hang => Pending::Hang(Box::new(super::hang::Consumer::new(track))),
			CatalogFormat::Msf => Pending::Msf(track.subscribe(None).into_inner()),
		};
		Self {
			pending,
			skip_unsupported_text: false,
		}
	}

	fn msf(&self, track: moq_net::track::Subscriber) -> super::msf::Consumer<E> {
		super::msf::Consumer::new(track).skip_unsupported_text(self.skip_unsupported_text)
	}

	/// The catalog consumer, once the track subscription is confirmed.
	///
	/// Resolves once, like a future: polling again after it returns the consumer panics.
	pub fn poll_ok(&mut self, waiter: &kio::Waiter) -> Poll<Result<Consumer<E>, crate::Error>> {
		match &mut self.pending {
			Pending::Hang(consumer) => ready!(consumer.poll_info(waiter))?,
			Pending::Msf(subscribing) => {
				let track = ready!(subscribing.poll_ok(waiter))?;
				self.pending = Pending::Done;
				let inner = State::Msf(self.msf(track));
				return Poll::Ready(Ok(Consumer { inner }));
			}
			Pending::Either(_) => return self.poll_either(waiter),
			Pending::Failed(err) => return Poll::Ready(Err(err.clone())),
			Pending::Done => panic!("catalog subscription polled after it resolved"),
		};
		let Pending::Hang(consumer) = std::mem::replace(&mut self.pending, Pending::Done) else {
			unreachable!("resolved the hang subscription above");
		};
		Poll::Ready(Ok(Consumer {
			inner: State::Hang(*consumer),
		}))
	}

	fn poll_either(&mut self, waiter: &kio::Waiter) -> Poll<Result<Consumer<E>, crate::Error>> {
		loop {
			let Pending::Either(either) = &mut self.pending else {
				unreachable!("polled as both");
			};
			match &mut **either {
				Either::Asking { hang, msf, .. } => {
					if let Answer::Asking(asking) = msf
						&& let Poll::Ready(answer) = asking.poll_ok(waiter)
					{
						*msf = answer.map_or(Answer::Refused, |track| Answer::Ready(Box::new(track)));
					}
					let answered = ready!(hang.poll_info(waiter));
					let Pending::Either(either) = std::mem::replace(&mut self.pending, Pending::Done) else {
						unreachable!("polled as both");
					};
					let Either::Asking { broadcast, hang, msf } = *either else {
						unreachable!("asking above");
					};
					let error = match answered {
						Ok(_) => {
							return Poll::Ready(Ok(Consumer {
								inner: State::Hang(*hang),
							}));
						}
						Err(error) => error,
					};
					let retry = Box::new(Retry::new(broadcast));
					let inner = match msf {
						Answer::Refused => {
							self.pending = Pending::Failed(error.clone());
							return Poll::Ready(Err(error));
						}
						Answer::Ready(track) => State::Fallback {
							msf: self.msf(*track),
							hang: *retry,
							unreadable: None,
						},
						// MSF may never answer, so hang is asked again meanwhile.
						Answer::Asking(msf) => {
							self.pending = Pending::Either(Box::new(Either::Refused { error, retry, msf }));
							continue;
						}
					};
					return Poll::Ready(Ok(Consumer { inner }));
				}
				Either::Refused { error, retry, msf } => {
					if let Poll::Ready(answer) = msf.poll_ok(waiter) {
						let error = error.clone();
						let Pending::Either(either) = std::mem::replace(&mut self.pending, Pending::Done) else {
							unreachable!("polled as both");
						};
						let Either::Refused { retry, .. } = *either else {
							unreachable!("refused above");
						};
						return match answer {
							// The retry goes on where it was.
							Ok(track) => Poll::Ready(Ok(Consumer {
								inner: State::Fallback {
									msf: self.msf(track),
									hang: *retry,
									unreadable: None,
								},
							})),
							Err(_) => {
								self.pending = Pending::Failed(error.clone());
								Poll::Ready(Err(error))
							}
						};
					}
					if let Poll::Ready((hang, first)) = retry.poll_first(waiter) {
						tracing::info!(broadcast = %retry.broadcast.info().path, "hang catalog answered before MSF; reading it");
						self.pending = Pending::Done;
						let inner = State::Primed {
							hang,
							first: Box::new(first),
						};
						return Poll::Ready(Ok(Consumer { inner }));
					}
					// Until the broadcast closes.
					if retry.broadcast.poll_closed(waiter).is_ready() {
						let error = error.clone();
						self.pending = Pending::Failed(error.clone());
						return Poll::Ready(Err(error));
					}
					return Poll::Pending;
				}
			}
		}
	}
}

/// The hang catalog asked again after a refusal, while MSF is awaited or read, with a backoff
/// between refusals.
///
/// It holds a [`moq_net::broadcast::Consumer`] to ask for the track and to see the broadcast
/// close; like any consumer, that does not keep the broadcast alive.
struct Retry<E: CatalogExt> {
	broadcast: moq_net::broadcast::Consumer,
	delay: Duration,
	/// [`HANG_RETRY_IDLE_MAX`] until MSF shows a catalog, then [`HANG_RETRY_MAX`].
	max: Duration,
	state: Retrying<E>,
}

enum Retrying<E: CatalogExt> {
	Waiting(Box<kio::clock::Sleep>),
	/// Asked, until its first catalog: a hang track that is accepted but then fails or ends
	/// without one leaves MSF in charge.
	Asking(Box<super::hang::Consumer<E>>),
	/// Its consumer was handed out with its first snapshot.
	Spent,
}

impl<E: CatalogExt> Retry<E> {
	/// Hang was just refused: ask again after the first delay.
	fn new(broadcast: moq_net::broadcast::Consumer) -> Self {
		Self {
			broadcast,
			delay: HANG_RETRY_MIN,
			max: HANG_RETRY_IDLE_MAX,
			state: Retrying::Waiting(Box::new(kio::clock::sleep(jitter(HANG_RETRY_MIN)))),
		}
	}

	/// MSF showed a catalog: from now on the retry may slow down to [`HANG_RETRY_MAX`].
	fn settle(&mut self) {
		self.max = HANG_RETRY_MAX;
	}

	/// MSF ended or failed, so nothing is shown: wait at most [`HANG_RETRY_IDLE_MAX`] again,
	/// cutting short a longer wait already under way.
	fn hurry(&mut self) {
		self.max = HANG_RETRY_IDLE_MAX;
		self.delay = self.delay.min(self.max);
		if let Retrying::Waiting(_) = self.state {
			self.state = Retrying::Waiting(Box::new(kio::clock::sleep(jitter(self.delay))));
		}
	}

	/// The hang consumer and its first snapshot, once a retry yields one. The retry is spent
	/// then.
	fn poll_first(&mut self, waiter: &kio::Waiter) -> Poll<(super::hang::Consumer<E>, moq_json::Timed<Catalog<E>>)> {
		loop {
			match &mut self.state {
				Retrying::Waiting(sleep) => {
					ready!(waiter.poll_future(std::pin::Pin::new(&mut **sleep)));
					self.state = match self.broadcast.track(CatalogFormat::Hang.track()) {
						Ok(track) => Retrying::Asking(Box::new(super::hang::Consumer::new(track))),
						Err(_) => self.wait(),
					};
				}
				Retrying::Asking(consumer) => match ready!(consumer.poll_next(waiter)) {
					Ok(Some(first)) => {
						let Retrying::Asking(consumer) = std::mem::replace(&mut self.state, Retrying::Spent) else {
							unreachable!("asking above");
						};
						return Poll::Ready((*consumer, first));
					}
					// A failed or empty retry is dropped here, with its subscription.
					Ok(None) | Err(_) => self.state = self.wait(),
				},
				Retrying::Spent => panic!("hang retry polled after it handed out its catalog"),
			}
		}
	}

	/// Wait the next delay, doubled after each refusal up to the current maximum.
	fn wait(&mut self) -> Retrying<E> {
		self.delay = (self.delay * 2).min(self.max);
		Retrying::Waiting(Box::new(kio::clock::sleep(jitter(self.delay))))
	}
}

/// Somewhere from half of `delay` up to `delay`, so readers refused together do not ask again
/// together.
fn jitter(delay: Duration) -> Duration {
	use rand::RngExt;
	delay.mul_f64(0.5 + kio::clock::rng().random::<f64>() / 2.0)
}

impl<E: CatalogExt> kio::Task for Subscribing<E> {
	type Output = Result<Consumer<E>, crate::Error>;

	fn poll(&mut self, waiter: &kio::Waiter) -> Poll<Self::Output> {
		self.poll_ok(waiter)
	}
}

impl<E: CatalogExt> Consumer<E> {
	/// Read `track` as a hang catalog, without waiting for its subscription: a refused
	/// subscription surfaces on the first read.
	pub fn hang(track: moq_net::track::Consumer) -> Self {
		Self {
			inner: State::Hang(super::hang::Consumer::new(track)),
		}
	}
}

impl<E: CatalogExt> Stream for Consumer<E> {
	type Ext = E;

	fn poll_next(&mut self, waiter: &kio::Waiter) -> Poll<crate::Result<Option<moq_json::Timed<Catalog<E>>>>> {
		loop {
			if let State::Fallback { hang, .. } | State::Awaiting { hang, .. } = &mut self.inner
				&& let Poll::Ready((consumer, first)) = hang.poll_first(waiter)
			{
				tracing::info!(broadcast = %hang.broadcast.info().path, "hang catalog answered; reading it instead of MSF");
				// The MSF subscription, if any, is released here with its consumer.
				self.inner = State::Hang(consumer);
				return Poll::Ready(Ok(Some(first)));
			}
			if let State::Primed { .. } = &self.inner {
				let State::Primed { hang, first } =
					std::mem::replace(&mut self.inner, State::Closed(CatalogFormat::Hang))
				else {
					unreachable!("primed above");
				};
				self.inner = State::Hang(hang);
				return Poll::Ready(Ok(Some(*first)));
			}
			let next = match &mut self.inner {
				State::Primed { .. } => unreachable!("read above"),
				State::Awaiting { hang, ended, .. } => {
					if hang.broadcast.poll_closed(waiter).is_pending() {
						return Poll::Pending;
					}
					// The stream ends as the MSF track did: cleanly, or with its failure.
					let ended = std::mem::replace(ended, Ok(()));
					self.inner = State::Closed(CatalogFormat::Msf);
					return Poll::Ready(ended.map(|()| None));
				}
				State::Fallback { msf, hang, unreadable } => {
					let ended = match ready!(msf.poll_read(waiter)) {
						super::msf::Read::Catalog(catalog) => {
							hang.settle();
							*unreadable = None;
							return Poll::Ready(Ok(Some(*catalog)));
						}
						// One catalog that cannot be read: the next one may be, so MSF stays.
						super::msf::Read::Unreadable(err) => {
							tracing::warn!(%err, "skipping an MSF catalog that cannot be read");
							*unreadable = Some(err);
							continue;
						}
						super::msf::Read::Ended => {
							tracing::info!("MSF catalog track ended; waiting for hang");
							Ok(())
						}
						super::msf::Read::Failed(err) => {
							tracing::warn!(%err, "MSF catalog track failed; waiting for hang");
							Err(err)
						}
					};
					// Hang may still come while the broadcast lives.
					let State::Fallback {
						mut hang, unreadable, ..
					} = std::mem::replace(&mut self.inner, State::Closed(CatalogFormat::Msf))
					else {
						unreachable!("falling back above");
					};
					hang.hurry();
					self.inner = State::Awaiting {
						hang,
						ended,
						unreadable,
					};
					continue;
				}
				State::Hang(consumer) => consumer.poll_next(waiter),
				State::Msf(consumer) => consumer.poll_next(waiter),
				State::Closed(_) => return Poll::Ready(Ok(None)),
			};
			if matches!(&next, Poll::Ready(Ok(None))) {
				// A follower still needs the format, but no ended subscription or decoder.
				self.inner = State::Closed(self.format());
			}
			return next;
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// `$future`, failing the test after ten minutes instead of hanging it.
	macro_rules! within {
		($future:expr) => {
			kio::clock::timeout(std::time::Duration::from_secs(600), $future)
				.await
				.expect("the test waited ten minutes")
		};
	}

	/// The next track requested of the broadcast, failing the test after ten minutes.
	macro_rules! next {
		($requests:expr) => {
			kio::clock::timeout(std::time::Duration::from_secs(600), $requests.requested_track())
		};
	}

	#[tokio::test(start_paused = true)]
	async fn eof_releases_each_catalog_subscription() {
		for format in [CatalogFormat::Hang, CatalogFormat::Msf] {
			let name = match format {
				CatalogFormat::Hang => hang::Catalog::DEFAULT_NAME,
				CatalogFormat::Msf => moq_msf::DEFAULT_NAME,
			};
			let broadcast = moq_net::broadcast::Info::new().produce();
			let track = broadcast
				.create_track(name, hang::Catalog::default_track_info())
				.unwrap();
			let mut consumer = Consumer::<()>::new(&broadcast.consume(), format).await.unwrap();
			assert!(track.subscription().is_some(), "{format:?}: subscribed");
			drop(track.clone().finish().unwrap());
			assert!(within!(consumer.next()).unwrap().is_none());
			assert!(
				track.subscription().is_none(),
				"{format:?}: EOF must release its subscriber"
			);
			assert_eq!(consumer.format(), format);
			assert!(within!(consumer.next()).unwrap().is_none());
		}
	}

	/// An MSF catalog in a frame of its own group, at `at` milliseconds, naming one audio track.
	/// Assert each gap is a jittered wait of the delay beside it, in seconds: from half of it up
	/// to all of it.
	fn assert_backoff(gaps: &[std::time::Duration], delays: &[u64]) {
		assert_eq!(gaps.len(), delays.len(), "{gaps:?}");
		for (gap, delay) in gaps.iter().zip(delays) {
			let delay = std::time::Duration::from_secs(*delay);
			assert!(*gap >= delay / 2 && *gap <= delay, "{gaps:?} against {delays:?}");
		}
	}

	fn msf_catalog(name: &str, at: u64) -> moq_net::frame::Frame {
		let json = format!(
			r#"{{"version":"draft-01","tracks":[{{"name":"{name}","packaging":"loc","role":"audio","codec":"opus","samplerate":48000,"channelConfig":"2"}}]}}"#
		);
		moq_net::frame::Frame::new(moq_net::Timestamp::from_millis(at).unwrap(), bytes::Bytes::from(json))
	}

	/// A broadcast with only MSF is read from MSF for as long as hang is refused. Hang is asked
	/// again one request at a time, about 1 s after the first refusal and then twice as long
	/// after each one, up to five minutes apart, each wait cut by up to half for jitter. Once the MSF track
	/// ends, hang is asked within five seconds, and only the broadcast closing ends the stream.
	#[tokio::test(start_paused = true)]
	async fn hang_or_msf_keeps_reading_msf_while_hang_is_refused() {
		let broadcast = moq_net::broadcast::Info::new().produce();
		let mut requests = broadcast.requests();
		let mut subscribing = Subscribing::<()>::hang_or_msf(&broadcast.consume());
		assert!(subscribing.poll_ok(&kio::Waiter::noop()).is_pending());
		let hang = within!(requests.requested_track()).unwrap();
		let msf = within!(requests.requested_track()).unwrap();
		assert_eq!(
			(hang.name(), msf.name()),
			(hang::Catalog::DEFAULT_NAME, moq_msf::DEFAULT_NAME)
		);
		hang.reject(moq_net::Error::Stream(moq_net::StreamError::NotFound));
		let track = msf.accept(hang::Catalog::default_track_info());
		let _first = track.append_group(msf_catalog("a", 0)).unwrap();
		let mut consumer = within!(kio::wait(|waiter| subscribing.poll_ok(waiter))).unwrap();
		assert_eq!(consumer.format(), CatalogFormat::Msf);
		assert!(
			within!(consumer.next())
				.unwrap()
				.unwrap()
				.value
				.audio
				.renditions
				.contains_key("a")
		);

		let started = kio::clock::now();
		let reader = tokio::spawn(async move {
			let mut names = Vec::new();
			let end = loop {
				match consumer.next().await {
					Ok(Some(next)) => names.extend(next.value.audio.renditions.into_keys()),
					end => break end.map(|_| ()),
				}
			};
			(consumer, names, end)
		});
		let mut gaps = Vec::new();
		let mut last = started;
		for _ in 0..10 {
			let retry = kio::clock::timeout(std::time::Duration::from_secs(600), requests.requested_track())
				.await
				.expect("hang is asked again")
				.unwrap();
			assert_eq!(retry.name(), hang::Catalog::DEFAULT_NAME);
			gaps.push(kio::clock::now().saturating_duration_since(last));
			last = kio::clock::now();
			retry.reject(moq_net::Error::Stream(moq_net::StreamError::NotFound));
		}
		let delays = [1, 2, 4, 8, 16, 32, 64, 128, 256, 300];
		assert_backoff(&gaps, &delays);
		let full = |(gap, delay): (&std::time::Duration, &u64)| *gap == std::time::Duration::from_secs(*delay);
		assert!(!gaps.iter().zip(&delays).all(full), "the waits are jittered: {gaps:?}");

		// MSF is still what is read after all those refusals.
		let _second = track.append_group(msf_catalog("b", 900_000)).unwrap();
		// Its track ending does not end the stream while the broadcast lives: hang is asked
		// again within five seconds, rather than five minutes, since nothing is shown.
		let ended = kio::clock::now();
		drop(track.clone().finish().unwrap());
		let retry = kio::clock::timeout(std::time::Duration::from_secs(600), requests.requested_track())
			.await
			.expect("hang is asked after MSF ends")
			.unwrap();
		assert!(kio::clock::now().saturating_duration_since(ended) <= std::time::Duration::from_secs(5));
		retry.reject(moq_net::Error::Stream(moq_net::StreamError::NotFound));
		assert!(!reader.is_finished(), "the stream waits for hang");

		// The broadcast closing ends it.
		drop((requests, broadcast));
		let (consumer, names, end) = kio::clock::timeout(std::time::Duration::from_secs(600), reader)
			.await
			.expect("the reader ends with the broadcast")
			.unwrap();
		assert_eq!(names, ["b"]);
		assert!(end.is_ok(), "the MSF track ended cleanly, and so does the stream");
		assert_eq!(consumer.format(), CatalogFormat::Msf);
	}

	/// Hang answering a retry replaces MSF from its first snapshot on, and lets the MSF track go.
	/// A retried hang track that is accepted but ends without a catalog leaves MSF in charge.
	#[tokio::test(start_paused = true)]
	async fn hang_or_msf_switches_to_hang_at_its_first_snapshot() {
		let broadcast = moq_net::broadcast::Info::new().produce();
		let mut requests = broadcast.requests();
		let mut subscribing = Subscribing::<()>::hang_or_msf(&broadcast.consume());
		assert!(subscribing.poll_ok(&kio::Waiter::noop()).is_pending());
		requests
			.requested_track()
			.await
			.unwrap()
			.reject(moq_net::Error::Stream(moq_net::StreamError::NotFound));
		let msf = requests
			.requested_track()
			.await
			.unwrap()
			.accept(hang::Catalog::default_track_info());
		let _first = msf.append_group(msf_catalog("a", 0)).unwrap();
		let mut consumer = within!(kio::wait(|waiter| subscribing.poll_ok(waiter))).unwrap();
		// Read on its own task, since a retry is only asked while the consumer is polled. A read
		// that never comes fails the test instead of hanging it.
		async fn recv<T>(read: &mut tokio::sync::mpsc::UnboundedReceiver<T>) -> T {
			kio::clock::timeout(std::time::Duration::from_secs(600), read.recv())
				.await
				.expect("a catalog is read")
				.expect("the reader is running")
		}
		let (seen, mut read) = tokio::sync::mpsc::unbounded_channel();
		let reader = tokio::spawn(async move {
			while let Ok(Some(next)) = consumer.next().await {
				let names: Vec<String> = next.value.audio.renditions.into_keys().collect();
				seen.send((names, consumer.format())).unwrap();
			}
		});
		assert_eq!(recv(&mut read).await, (vec!["a".to_string()], CatalogFormat::Msf));

		// The first retry is accepted but ends with no catalog: MSF stays.
		let empty = requests
			.requested_track()
			.await
			.unwrap()
			.accept(hang::Catalog::default_track_info());
		drop(empty.clone().finish().unwrap());
		drop(empty);
		let _second = msf.append_group(msf_catalog("b", 2_000)).unwrap();
		assert_eq!(recv(&mut read).await, (vec!["b".to_string()], CatalogFormat::Msf));
		assert!(msf.subscription().is_some());

		// The next retry has a catalog: it is read from then on, and MSF is let go.
		let retried = kio::clock::timeout(std::time::Duration::from_secs(600), requests.requested_track())
			.await
			.expect("hang is asked again")
			.unwrap();
		assert_eq!(retried.name(), hang::Catalog::DEFAULT_NAME);
		let mut json = moq_json::snapshot::Config::default();
		json.deltas = false;
		let mut hang = moq_json::snapshot::Producer::new(retried.accept(hang::Catalog::default_track_info()), json);
		let mut catalog = Catalog::<()>::default();
		let config = hang::catalog::AudioConfig::new(hang::catalog::AudioCodec::Opus, 48_000, 2);
		catalog.audio.renditions.insert("h".to_string(), config);
		hang.update(&catalog, moq_net::Timestamp::from_millis(4_000).unwrap())
			.unwrap();
		assert_eq!(recv(&mut read).await, (vec!["h".to_string()], CatalogFormat::Hang));
		assert!(msf.subscription().is_none(), "the MSF track is let go");
		reader.abort();
	}

	/// A publisher that leaves the MSF request unanswered does not hold hang back: hang is asked
	/// again meanwhile, and a retry with a catalog resolves the subscription to hang.
	#[tokio::test(start_paused = true)]
	async fn hang_or_msf_asks_hang_again_while_msf_is_unanswered() {
		let broadcast = moq_net::broadcast::Info::new().produce();
		let mut requests = broadcast.requests();
		let started = kio::clock::now();
		let mut subscribing = Subscribing::<()>::hang_or_msf(&broadcast.consume());
		// The subscription is handed back too, so the test sees what it still holds.
		let resolved = tokio::spawn(async move {
			let consumer = kio::wait(|waiter| subscribing.poll_ok(waiter)).await;
			(consumer, subscribing)
		});
		let hang = next!(requests).await.expect("hang is asked").unwrap();
		assert_eq!(hang.name(), hang::Catalog::DEFAULT_NAME);
		hang.reject(moq_net::Error::Stream(moq_net::StreamError::NotFound));
		// The MSF request is held, never answered.
		let msf = next!(requests).await.expect("MSF is asked").unwrap();
		assert_eq!(msf.name(), moq_msf::DEFAULT_NAME);
		assert!(msf.subscription().is_some(), "MSF is still awaited");

		let first = next!(requests).await.expect("hang is asked again").unwrap();
		assert_eq!(first.name(), hang::Catalog::DEFAULT_NAME);
		let at = kio::clock::now();
		first.reject(moq_net::Error::Stream(moq_net::StreamError::NotFound));

		let second = next!(requests).await.expect("hang is asked a third time").unwrap();
		let gaps = [
			at.saturating_duration_since(started),
			kio::clock::now().saturating_duration_since(at),
		];
		assert_backoff(&gaps, &[1, 2]);
		let mut json = moq_json::snapshot::Config::default();
		json.deltas = false;
		let mut hang = moq_json::snapshot::Producer::new(second.accept(hang::Catalog::default_track_info()), json);
		let mut catalog = Catalog::<()>::default();
		let config = hang::catalog::AudioConfig::new(hang::catalog::AudioCodec::Opus, 48_000, 2);
		catalog.audio.renditions.insert("h".to_string(), config);
		hang.update(&catalog, moq_net::Timestamp::from_millis(3_000).unwrap())
			.unwrap();

		let (consumer, _subscribing) = kio::clock::timeout(std::time::Duration::from_secs(600), resolved)
			.await
			.expect("the subscription resolves")
			.unwrap();
		let mut consumer = consumer.expect("to hang");
		assert_eq!(consumer.format(), CatalogFormat::Hang);
		assert!(msf.subscription().is_none(), "the MSF request is let go");
		let snapshot = kio::clock::timeout(std::time::Duration::from_secs(600), consumer.next())
			.await
			.expect("the retry's first catalog is read")
			.unwrap()
			.expect("the retry's first catalog");
		assert_eq!(snapshot.value.audio.renditions.into_keys().collect::<Vec<_>>(), ["h"]);
	}

	/// When MSF answers after hang was asked again, the retry goes on where it was rather than
	/// starting over.
	#[tokio::test(start_paused = true)]
	async fn hang_or_msf_keeps_its_backoff_when_msf_answers_late() {
		let broadcast = moq_net::broadcast::Info::new().produce();
		let mut requests = broadcast.requests();
		let started = kio::clock::now();
		let mut subscribing = Subscribing::<()>::hang_or_msf(&broadcast.consume());
		let resolved = tokio::spawn(async move { kio::wait(|waiter| subscribing.poll_ok(waiter)).await });
		let reject = moq_net::Error::Stream(moq_net::StreamError::NotFound);
		next!(requests).await.unwrap().unwrap().reject(reject.clone());
		let msf = next!(requests).await.unwrap().unwrap();
		next!(requests).await.unwrap().unwrap().reject(reject.clone());
		let first = kio::clock::now();
		assert_backoff(&[first.saturating_duration_since(started)], &[1]);

		// MSF answers right after the first retry is refused. Starting over would ask again
		// within 1 s; going on waits 1 to 2 s.
		let msf = msf.accept(hang::Catalog::default_track_info());
		let _group = msf.append_group(msf_catalog("a", 1_000)).unwrap();
		let mut consumer = kio::clock::timeout(std::time::Duration::from_secs(600), resolved)
			.await
			.expect("the subscription resolves")
			.unwrap()
			.expect("to MSF");
		assert_eq!(consumer.format(), CatalogFormat::Msf);
		let reader = tokio::spawn(async move { while let Ok(Some(_)) = consumer.next().await {} });
		next!(requests).await.expect("hang is asked again").unwrap();
		assert_backoff(&[kio::clock::now().saturating_duration_since(first)], &[2]);
		reader.abort();
	}

	/// An MSF catalog that cannot be read is skipped and the next one is read. An MSF track that
	/// fails leaves the stream waiting for hang, asked within five seconds since nothing is
	/// shown, and a hang catalog then takes over.
	#[tokio::test(start_paused = true)]
	async fn hang_or_msf_outlives_a_bad_or_broken_msf_catalog() {
		let broadcast = moq_net::broadcast::Info::new().produce();
		let mut requests = broadcast.requests();
		let mut subscribing = Subscribing::<()>::hang_or_msf(&broadcast.consume());
		assert!(subscribing.poll_ok(&kio::Waiter::noop()).is_pending());
		let reject = || moq_net::Error::Stream(moq_net::StreamError::NotFound);
		next!(requests).await.unwrap().unwrap().reject(reject());
		let track = next!(requests)
			.await
			.unwrap()
			.unwrap()
			.accept(hang::Catalog::default_track_info());
		let unreadable = moq_net::frame::Frame::new(moq_net::Timestamp::ZERO, bytes::Bytes::from_static(b"{"));
		let _bad = track.append_group(unreadable).unwrap();
		let mut consumer = kio::clock::timeout(
			std::time::Duration::from_secs(600),
			kio::wait(|waiter| subscribing.poll_ok(waiter)),
		)
		.await
		.unwrap()
		.unwrap();

		let (seen, mut read) = tokio::sync::mpsc::unbounded_channel();
		let reader = tokio::spawn(async move {
			while let Ok(Some(next)) = consumer.next().await {
				let names: Vec<String> = next.value.audio.renditions.into_keys().collect();
				seen.send((names, consumer.format())).unwrap();
			}
		});
		async fn recv<T>(read: &mut tokio::sync::mpsc::UnboundedReceiver<T>) -> T {
			kio::clock::timeout(std::time::Duration::from_secs(600), read.recv())
				.await
				.expect("a catalog is read")
				.expect("the reader is running")
		}

		// The unreadable catalog is skipped. With nothing shown, hang is asked again at most five
		// seconds apart.
		let mut last = kio::clock::now();
		let mut gaps = Vec::new();
		for _ in 0..4 {
			let retry = next!(requests).await.expect("hang is asked again").unwrap();
			assert_eq!(retry.name(), hang::Catalog::DEFAULT_NAME);
			gaps.push(kio::clock::now().saturating_duration_since(last));
			last = kio::clock::now();
			retry.reject(reject());
		}
		assert_backoff(&gaps, &[1, 2, 4, 5]);
		assert!(!reader.is_finished(), "an unreadable catalog does not end the stream");

		// The next one is read.
		let _good = track.append_group(msf_catalog("a", 1_000)).unwrap();
		assert_eq!(recv(&mut read).await, (vec!["a".to_string()], CatalogFormat::Msf));

		// The MSF track breaks off: the publisher drops it, and refuses the renewed request.
		let pending = next!(requests).await.unwrap().unwrap();
		assert_eq!(pending.name(), hang::Catalog::DEFAULT_NAME);
		pending.reject(reject());
		drop(track);
		let renewed = next!(requests).await.expect("MSF is asked again").unwrap();
		assert_eq!(renewed.name(), moq_msf::DEFAULT_NAME);
		let broke = kio::clock::now();
		renewed.reject(reject());
		let retried = next!(requests).await.expect("hang is asked again").unwrap();
		assert_eq!(retried.name(), hang::Catalog::DEFAULT_NAME);
		assert!(kio::clock::now().saturating_duration_since(broke) <= std::time::Duration::from_secs(5));
		let mut json = moq_json::snapshot::Config::default();
		json.deltas = false;
		let mut hang = moq_json::snapshot::Producer::new(retried.accept(hang::Catalog::default_track_info()), json);
		let mut catalog = Catalog::<()>::default();
		let config = hang::catalog::AudioConfig::new(hang::catalog::AudioCodec::Opus, 48_000, 2);
		catalog.audio.renditions.insert("h".to_string(), config);
		hang.update(&catalog, moq_net::Timestamp::from_millis(5_000).unwrap())
			.unwrap();
		assert_eq!(recv(&mut read).await, (vec!["h".to_string()], CatalogFormat::Hang));
		reader.abort();
	}

	/// Both catalogs refused fails the subscription with hang's error, not MSF's, whether MSF
	/// is refused before or after hang's refusal is seen.
	#[tokio::test(start_paused = true)]
	async fn hang_or_msf_fails_with_hangs_error_when_both_are_refused() {
		for msf_late in [false, true] {
			let broadcast = moq_net::broadcast::Info::new().produce();
			let mut requests = broadcast.requests();
			let mut subscribing = Subscribing::<()>::hang_or_msf(&broadcast.consume());
			assert!(subscribing.poll_ok(&kio::Waiter::noop()).is_pending());
			let hangs = moq_net::Error::Stream(moq_net::StreamError::NotFound);
			let msfs = moq_net::Error::Stream(moq_net::StreamError::Unauthorized);
			let hang = within!(requests.requested_track()).unwrap();
			assert_eq!(hang.name(), hang::Catalog::DEFAULT_NAME);
			let msf = within!(requests.requested_track()).unwrap();
			assert_eq!(msf.name(), moq_msf::DEFAULT_NAME);
			hang.reject(hangs.clone());
			if msf_late {
				// The refusal of hang is seen while MSF is still asked.
				for _ in 0..10 {
					tokio::task::yield_now().await;
					assert!(subscribing.poll_ok(&kio::Waiter::noop()).is_pending());
				}
			}
			msf.reject(msfs);
			let Err(err) = within!(kio::wait(|waiter| subscribing.poll_ok(waiter))) else {
				panic!("both were refused");
			};
			assert_eq!(err.to_string(), crate::Error::from(hangs).to_string(), "{msf_late}");
			drop(requests);
		}
	}

	/// A skipped MSF catalog can be told: `unreadable` names it until a later one is read.
	#[tokio::test(start_paused = true)]
	async fn hang_or_msf_tells_a_skipped_msf_catalog() {
		let broadcast = moq_net::broadcast::Info::new().produce();
		let mut requests = broadcast.requests();
		let mut subscribing = Subscribing::<()>::hang_or_msf(&broadcast.consume());
		assert!(subscribing.poll_ok(&kio::Waiter::noop()).is_pending());
		let refused = || moq_net::Error::Stream(moq_net::StreamError::NotFound);
		within!(requests.requested_track()).unwrap().reject(refused());
		let track = within!(requests.requested_track())
			.unwrap()
			.accept(hang::Catalog::default_track_info());
		let unreadable = moq_net::frame::Frame::new(moq_net::Timestamp::ZERO, bytes::Bytes::from_static(b"{"));
		let _bad = track.append_group(unreadable).unwrap();
		let mut consumer = within!(kio::wait(|waiter| subscribing.poll_ok(waiter))).unwrap();
		assert!(consumer.unreadable().is_none(), "nothing read yet");

		within!(kio::wait(|waiter| match consumer.poll_next(waiter) {
			Poll::Pending if consumer.unreadable().is_some() => Poll::Ready(()),
			Poll::Pending => Poll::Pending,
			Poll::Ready(next) => panic!("the unreadable catalog is skipped, not {next:?}"),
		}));

		let _good = track.append_group(msf_catalog("a", 1_000)).unwrap();
		within!(consumer.next()).unwrap().expect("the readable catalog");
		assert!(consumer.unreadable().is_none(), "a readable catalog clears it");
		drop(requests);
	}

	/// A publisher lost while MSF is read, its MSF track failing and then its broadcast closing,
	/// ends the stream with the failure rather than cleanly.
	#[tokio::test(start_paused = true)]
	async fn hang_or_msf_ends_with_the_msf_failure() {
		let broadcast = moq_net::broadcast::Info::new().produce();
		let mut requests = broadcast.requests();
		let mut subscribing = Subscribing::<()>::hang_or_msf(&broadcast.consume());
		assert!(subscribing.poll_ok(&kio::Waiter::noop()).is_pending());
		let refused = || moq_net::Error::Stream(moq_net::StreamError::NotFound);
		within!(requests.requested_track()).unwrap().reject(refused());
		let track = within!(requests.requested_track())
			.unwrap()
			.accept(hang::Catalog::default_track_info());
		let group = track.append_group(msf_catalog("a", 0)).unwrap();
		let mut consumer = within!(kio::wait(|waiter| subscribing.poll_ok(waiter))).unwrap();
		within!(consumer.next()).unwrap().expect("the MSF catalog");

		// The publisher drops everything unfinished.
		drop((group, track, requests, broadcast));
		assert!(within!(consumer.next()).is_err(), "a lost publisher is a failure");
	}

	/// A consumer that fell back to MSF still tells the MPEG-TS tracks MSF lists.
	#[tokio::test(start_paused = true)]
	async fn hang_or_msf_keeps_the_mpeg2ts_tracks_of_msf() {
		let broadcast = moq_net::broadcast::Info::new().produce();
		let mut requests = broadcast.requests();
		let mut subscribing = Subscribing::<()>::hang_or_msf(&broadcast.consume());
		assert!(subscribing.poll_ok(&kio::Waiter::noop()).is_pending());
		within!(requests.requested_track())
			.unwrap()
			.reject(moq_net::Error::Stream(moq_net::StreamError::NotFound));
		let track = within!(requests.requested_track())
			.unwrap()
			.accept(hang::Catalog::default_track_info());
		let json = r#"{"version":"draft-01","tracks":[{"name":"ts","packaging":"mpeg2ts"}]}"#;
		let _group = track
			.append_group(moq_net::frame::Frame::new(
				moq_net::Timestamp::ZERO,
				bytes::Bytes::from(json),
			))
			.unwrap();
		let mut consumer = within!(kio::wait(|waiter| subscribing.poll_ok(waiter))).unwrap();
		within!(consumer.next()).unwrap().expect("the MSF catalog");
		assert_eq!(consumer.format(), CatalogFormat::Msf);
		assert_eq!(consumer.mpeg2ts().len(), 1);
	}

	/// Either encoding yields a snapshot at the timestamp the producer stamped it with.
	#[tokio::test(start_paused = true)]
	async fn each_format_yields_the_publish_timestamp() {
		for format in [CatalogFormat::Hang, CatalogFormat::Msf] {
			let mut broadcast = moq_net::broadcast::Info::new().produce();
			let mut producer = super::super::Producer::<()>::new(&mut broadcast, Default::default()).unwrap();
			let mut consumer = Consumer::<()>::new(&broadcast.consume(), format).await.unwrap();

			let at = moq_net::Timestamp::from_millis(60_000).unwrap();
			producer
				.mutate(
					|catalog| {
						let config = hang::catalog::AudioConfig::new(hang::catalog::AudioCodec::Opus, 48_000, 2);
						catalog.audio.renditions.insert("a".to_string(), config);
					},
					at,
				)
				.unwrap();

			let next = consumer.next().await.unwrap().expect("a snapshot");
			assert_eq!(next.at, at, "{format:?}");
			assert!(next.value.audio.renditions.contains_key("a"), "{format:?}");
		}
	}
}
