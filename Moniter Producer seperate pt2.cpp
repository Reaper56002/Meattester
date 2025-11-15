Producer process:
void producer {
        ItemType Item;
        while (true) {
            Item = new ItemType;
            ProducerConsumer.insert(Item);
    }
}
Consumer process:
void consumer {
    ItemType Item;
    while (true) {
        Item = ProducerConsumer.remove();
        process(Item);
    }
}