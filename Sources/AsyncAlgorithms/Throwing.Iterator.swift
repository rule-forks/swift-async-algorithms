extension Throwing {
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

extension Throwing.Iterator: AsyncIteratorProtocol {
    @inlinable
    mutating func next(isolation actor: isolated (any Actor)?) async throws(any Swift.Error) -> Base.Element? {
        try await iterator.next(isolation: actor)
    }
}
