@usableFromInline
struct Throwing<Base: AsyncSequence> {
    @usableFromInline
    let base: Base

    @inlinable
    init(base: Base) {
        self.base = base
    }
}

extension Throwing: AsyncSequence {
    @usableFromInline
    typealias Element = Base.Element

    @inlinable
    func makeAsyncIterator() -> Iterator {
        Iterator(iterator: base.makeAsyncIterator())
    }
}

extension Throwing: Sendable where Base: Sendable {}
