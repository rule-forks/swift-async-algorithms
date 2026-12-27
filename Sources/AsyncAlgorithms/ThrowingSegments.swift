@usableFromInline
struct ThrowingSegments<Base: AsyncSequence> where Base.Element: AsyncSequence {
    @usableFromInline
    let base: Base

    @inlinable
    init(base: Base) {
        self.base = base
    }
}

extension ThrowingSegments: AsyncSequence {
    @usableFromInline
    typealias Element = Throwing<Base.Element>

    @inlinable
    func makeAsyncIterator() -> Iterator {
        Iterator(iterator: base.makeAsyncIterator())
    }
}
