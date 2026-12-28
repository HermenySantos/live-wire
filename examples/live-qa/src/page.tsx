import { createLiveWireClient, type LiveWireError } from "@live-wire/client";
import { useConnectionStatus, useLiveEvent, usePending, useRoom } from "@live-wire/react";
import { type FormEvent, StrictMode, useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import "./page.css";
import { LIVE_PATH, MAX_QUESTION_LENGTH, QA_ROOM, qaEvents } from "./schema.ts";

// One client for the page, created outside React so that no render can open a second connection.
const url = new URL(LIVE_PATH, window.location.href);
url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
// Passes ?host=... on. The server decides what it is worth.
url.search = window.location.search;
const client = createLiveWireClient({ url: url.href, events: qaEvents });

interface Question {
  readonly seq: number;
  readonly text: string;
  readonly answered: boolean;
}

function App() {
  // From the start of the room, so a late visitor gets the questions asked so far.
  const room = useRoom(client, QA_ROOM, { sinceSeq: 0 });
  const [questions, setQuestions] = useState<readonly Question[]>([]);

  useLiveEvent(client, QA_ROOM, "question", ({ text }, { seq }) => {
    setQuestions((all) => [...all, { seq, text, answered: false }]);
  });
  useLiveEvent(client, QA_ROOM, "answered", ({ question }) => {
    setQuestions((all) => all.map((q) => (q.seq === question ? { ...q, answered: true } : q)));
  });
  // The server restarted, or has forgotten the oldest questions. An app with a database would
  // load them from there. This one starts over.
  useEffect(() => client.onResync(() => setQuestions([])), []);

  if (room.state === "failed") return <p role="alert">Could not join: {room.error.message}</p>;
  return (
    <main>
      <h1>Live Q&amp;A</h1>
      <Connection />
      <Ask />
      <HostQueue />
      <Questions questions={questions} />
    </main>
  );
}

function Connection() {
  const { state } = useConnectionStatus(client);
  if (state === "open") return null;
  return (
    <p className="notice" role="status">
      {state === "closed" ? "Disconnected. Reload the page." : "Connecting..."}
    </p>
  );
}

function describe({ code }: LiveWireError): string {
  if (code === "queue_full") return "Too many questions are waiting. Try again in a moment.";
  if (code === "rate_limited") return "That was a lot of questions. Wait a moment.";
  return "That did not work. Try again.";
}

function Ask() {
  const isOnline = useConnectionStatus(client).state === "open";
  const [text, setText] = useState("");
  const [note, setNote] = useState("");
  useEffect(() => client.onError((error) => setNote(describe(error))), []);
  useEffect(
    () =>
      client.onDecision(({ decision }) => {
        const isApproved = decision === "approved";
        setNote(
          isApproved ? "The host picked your question." : "The host passed on your question.",
        );
      }),
    [],
  );

  function submit(event: FormEvent) {
    event.preventDefault();
    client.emit(QA_ROOM, "question", { text });
    setText("");
    setNote("Sent. It appears here once the host approves it.");
  }

  return (
    <form onSubmit={submit}>
      <label htmlFor="question">Your question</label>
      <div className="row">
        <input
          id="question"
          value={text}
          maxLength={MAX_QUESTION_LENGTH}
          autoComplete="off"
          onChange={(event) => setText(event.target.value)}
        />
        <button type="submit" disabled={!isOnline || text.trim() === ""}>
          Ask
        </button>
      </div>
      <p className="note" role="status">
        {note}
      </p>
    </form>
  );
}

/** Only the host has a queue. For everyone else `usePending` is undefined. */
function HostQueue() {
  const isOnline = useConnectionStatus(client).state === "open";
  const pending = usePending(client, QA_ROOM);
  if (!pending) return null;
  return (
    <section className="queue">
      <h2>Waiting for you ({pending.length})</h2>
      <ul>
        {pending.map((item) => (
          <li key={item.id}>
            <span>{item.type === "question" && item.data.text}</span>
            <button
              type="button"
              disabled={!isOnline}
              onClick={() => client.approve(QA_ROOM, item.id)}
            >
              Approve
            </button>
            <button
              type="button"
              className="quiet"
              disabled={!isOnline}
              onClick={() => client.reject(QA_ROOM, item.id)}
            >
              Reject
            </button>
          </li>
        ))}
      </ul>
    </section>
  );
}

function Questions({ questions }: { readonly questions: readonly Question[] }) {
  const isOnline = useConnectionStatus(client).state === "open";
  const isHost = usePending(client, QA_ROOM) !== undefined;
  return (
    <section>
      <h2>Questions</h2>
      {questions.length === 0 && <p className="note">None yet.</p>}
      <ul>
        {questions.map(({ seq, text, answered }) => (
          <li key={seq} className={answered ? "answered" : undefined}>
            <span>{text}</span>
            {answered && <small>Answered</small>}
            {isHost && !answered && (
              <button
                type="button"
                className="quiet"
                disabled={!isOnline}
                onClick={() => client.emit(QA_ROOM, "answered", { question: seq })}
              >
                Mark answered
              </button>
            )}
          </li>
        ))}
      </ul>
    </section>
  );
}

const root = document.getElementById("root");
if (!root) throw new Error("The page has no #root");
createRoot(root).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
