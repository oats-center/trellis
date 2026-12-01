import { AsyncResult, type BaseError, Result } from "@oatscenter/result";
import { logger, type LoggerLike } from "./globals.ts";
import { logFailure } from "./session/handler_errors.ts";

export class TrellisTasks {
  #tasks: Record<string, Promise<Result<void, BaseError>>> = {};

  #log: LoggerLike;

  constructor(opts: { log?: LoggerLike }) {
    this.#log = opts.log ?? logger;
  }

  /*
   * Add a task to the task queue
   */
  add<E extends BaseError>(name: string, task: AsyncResult<void, E>) {
    if (name in this.#tasks) {
      this.#log.error({ name }, "Task already running?");
      throw new Error(`Task ${name} already running`);
    }
    this.#log.debug({ name }, "Added task");
    const tracked = task.then((r: Result<void, E>) => {
      if (Result.isErr(r)) {
        logFailure(this.#log, r.error, { extra: { task: name } });
      }

      return r;
    });
    this.#tasks[name] = tracked;
    const cleanup = () => {
      if (this.#tasks[name] === tracked) {
        delete this.#tasks[name];
      }
    };
    void tracked.then(cleanup, cleanup);
  }

  wait(): AsyncResult<void, BaseError> {
    const active = Object.values(this.#tasks);
    if (active.length === 0) {
      return AsyncResult.ok(undefined);
    }
    return AsyncResult.any(active);
  }
}
