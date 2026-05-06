use std::{
    sync::mpsc::{self, Receiver, SyncSender},
    thread,
};

enum ActorMessage {
    Get(SyncSender<i32>),
    Add,
    Minus,
}

struct Actor {
    receiver: Receiver<ActorMessage>,
    count: i32,
}

impl Actor {
    fn new(receiver: Receiver<ActorMessage>) -> Self {
        Actor { receiver, count: 0 }
    }

    fn handle_actor_message(&mut self, message: ActorMessage) {
        match message {
            ActorMessage::Get(sender) => sender.send(self.count).unwrap(),
            ActorMessage::Add => self.count += 1,
            ActorMessage::Minus => self.count -= 1,
        }
    }

    fn run(&mut self) {
        while let Ok(input) = self.receiver.recv() {
            self.handle_actor_message(input);
        }
    }
}

fn main() {
    let (tx, rx) = mpsc::sync_channel::<ActorMessage>(32);

    let (tx2, rx2) = mpsc::sync_channel::<i32>(1);

    let handle = thread::spawn(move || {
        let mut actor = Actor::new(rx);

        actor.run();
    });

    tx.send(ActorMessage::Add).unwrap();
    tx.send(ActorMessage::Add).unwrap();
    tx.send(ActorMessage::Add).unwrap();
    tx.send(ActorMessage::Add).unwrap();
    tx.send(ActorMessage::Minus).unwrap();

    tx.send(ActorMessage::Get(tx2)).unwrap();
    let count = rx2.recv().unwrap();
    println!("{}", count);

    drop(tx);

    if let Err(e) = handle.join() {
        println!("thread error: {:?}", e);
    };
}
