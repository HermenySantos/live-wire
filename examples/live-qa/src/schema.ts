import { defineEvents } from "@live-wire/core";
import { z } from "zod";

export const QA_ROOM = "qa:main";
/** The WebSocket path, next to the page on the same port. */
export const LIVE_PATH = "/live";
export const MAX_QUESTION_LENGTH = 280;

/** Shared by the server and the page. */
export const qaEvents = defineEvents(
  {
    question: z.object({ text: z.string().trim().min(1).max(MAX_QUESTION_LENGTH) }),
    /** The host is done with a question. A question is known by its seq. */
    answered: z.object({ question: z.number().int().positive() }),
  },
  // Nobody but the host sees a question before the host approves it.
  { question: { moderated: true } },
);

export type QaEvents = typeof qaEvents.schemas;
