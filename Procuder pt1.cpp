monitor ProducerConsumer {
    condition unconsumed, availableSlots;
    BufferADT buffer; // Some abstract data type for a buffer
// insert adds an item to the shared buffer
    void insert (ItemType Item) {
        boolean OnlyItem; // Will this be the only item in the buffer?
        lock.acquire();
        while (buffer.full())
        //while loop for mesa style. If using Hansen or Hoare style; it needs
        //to be using if (buffer.full()) here
            availableSlots.wait(); // sleep if no room
// If empty, then Item will be the only one after we add it
        onlyItem = buffer.empty();
        buffer.insert(item);
        if (onlyItem) { // it’s ok to not check this as signal would do no harm
            if nobody waits on this condition
// wake up any consumer waiting for items
            unconsumed.signal();
        }
        lock.release();
}
// remove item from the shared buffer
        ItemType remove() {
        ItemType item;
        boolean atCapacity; // Is buffer currently at capacity?
        lock.acquire();
        while (buffer.empty())
//while loop for mesa style. If using Hansen or Hoare style; it needs
//to be using if (buffer.empty()) here
            unconsumed.wait(); // sleep until producer signals
// If full, there will be one space in the buffer after we remove
        atCapacity = buffer.full();
    Item = buffer.remove();
    if (atCapacity) { // it’s ok to not check this as signal would do no
            harm if nobody waits on this condition
// We have moved from being at capacity to one
// under capacity. Signal any producer who might
// be waiting to add items.
            availableSlots.signal();
    }
    lock.release();
    }
} // end monitor