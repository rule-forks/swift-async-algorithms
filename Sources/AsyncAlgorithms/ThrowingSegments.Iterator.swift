extension ThrowingSegments {
    @usableFromInline
    struct Iterator {
        @usableFromInline
        var iterator: Base.AsyncIterator

        @inlinable
        init(iterator: Base.AsyncIterator) {
            self.iterator = iterator
        }
    }
}

extension ThrowingSegments.Iterator: AsyncIteratorProtocol {
    @inlinable
    mutating func next(isolation actor: isolated (any Actor)?) async throws(any Swift.Error) -> Throwing<Base.Element>? {
        guard let segment = try await iterator.next(isolation: actor) else { return nil }
        return Throwing(base: segment)
    }
}
