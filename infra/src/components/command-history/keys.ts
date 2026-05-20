import {BindingKey} from "@loopback/core";
import {CommandHistoryComponent} from "./command-history.component";
import {CommandHistoryCleanupObserver} from "./observers";
import type {CommandHistoryBroadcaster} from "./services/command-history-broadcaster.service";

export namespace CommandHistoryBindings {
    export const COMPONENT = BindingKey.create<CommandHistoryComponent>('components.CommandHistoryComponent');
    export const CLEANUP_OBSERVER = BindingKey.create<CommandHistoryCleanupObserver>('commandHistory.Cleanup.Observer');
    export const BROADCASTER = BindingKey.create<CommandHistoryBroadcaster>('commandHistory.Broadcaster');
}
