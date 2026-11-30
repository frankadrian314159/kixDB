//! The loop-heavy q of `examples/loops` gives the answers worked out apart from q.
use kixdb::Server;

#[test]
fn the_cases_of_the_loops_corpus_give_their_answers() {
    let mut c = Server::new().connect();
    c.eval("\\l examples/loops/corpus.q").unwrap();
    assert_eq!(c.eval("count cases").unwrap().to_string(), "15");
    let wrong = c.eval("check[]").unwrap();
    assert_eq!(wrong.count(), 0, "{wrong}");
}
