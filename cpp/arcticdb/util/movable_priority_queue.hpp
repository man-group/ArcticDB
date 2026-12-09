/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <queue>

namespace arcticdb {

template<typename T, typename Sequence = std::vector<T>, typename Compare = std::less<typename Sequence::value_type>>
class movable_priority_queue : std::priority_queue<T, Sequence, Compare> {
  public:
    typedef typename Sequence::value_type value_type;

    explicit movable_priority_queue(const Compare& compare, const Sequence& sequence) :
        std::priority_queue<T, Sequence, Compare>(compare, sequence) {}

    explicit movable_priority_queue(const Compare& compare = Compare(), Sequence&& sequence = Sequence()) :
        std::priority_queue<T, Sequence, Compare>(compare, std::move(sequence)) {}

    using std::priority_queue<T, Sequence, Compare>::empty;
    using std::priority_queue<T, Sequence, Compare>::size;
    using std::priority_queue<T, Sequence, Compare>::top;
    using std::priority_queue<T, Sequence, Compare>::push;
    using std::priority_queue<T, Sequence, Compare>::pop;
    using std::priority_queue<T, Sequence, Compare>::emplace;
    using std::priority_queue<T, Sequence, Compare>::swap;

    value_type pop_top() {
#ifdef __glibcxx_requires_nonempty
        __glibcxx_requires_nonempty();
#endif

        // arrange so that back contains desired
        std::pop_heap(this->c.begin(), this->c.end(), this->comp);
        value_type top = std::move(this->c.back());
        this->c.pop_back();
        return top;
    }
};

} // namespace arcticdb