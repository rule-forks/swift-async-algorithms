internal import Async_Channel
internal import Lock

struct ChannelStorage<Element: Sendable, Failure: Swift.Error>: ~Copyable, Sendable {
    typealias Channel = Async.Channel<Element, Failure>

    struct State: ~Copyable {
        var sender: Channel.Sender?
        var failure: Failure?
    }

    let receiver: Channel.Receiver.Held

    // SAFETY: `finish()` and `fail(_:)` are synchronous, so an actor cannot hold the sender; the sender and the error change together, which an atomic cannot do.
    let state: Lock<State>

    init() {
        let ends = Channel.ends(capacity: .zero)
        receiver = ends.receiver.hold()
        state = Lock(State(sender: ends.sender, failure: nil))
    }
}

extension ChannelStorage {
    func send(element: Element) async {
        guard let sender = state.withLock({ $0.sender?.another() }) else { return }
        if case .refused(let element, .full) = sender.offer(element) { _ = await sender.send(element) }
        sender.finish()
    }

    func finish(error: Failure? = nil) {
        let sender = state.withLock { state -> Channel.Sender? in
            guard let sender = state.sender.take() else { return nil }
            if !sender.isAwaited { state.failure = error }
            return sender
        }
        guard let sender else { return }
        if let error, sender.isAwaited { sender.fail(error) } else { sender.finish() }
        receiver.abandon()
    }

    func next() async throws(Failure) -> Element? {
        if state.withLock({ $0.sender != nil }) {
            if let element = receiver.poll() { return element }
            do throws(Channel.Interruption) {
                if let element = try await receiver.next() { return element }
            } catch {
                guard case .failed(let failure) = error else { return nil }
                throw failure
            }
        }
        if let failure = state.withLock({ $0.failure.take() }) { throw failure }
        return nil
    }
}
