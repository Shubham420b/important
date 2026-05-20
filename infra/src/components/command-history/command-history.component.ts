import {
    BindingScope,
    Component,
    Constructor,
    ContextTags,
    injectable,
    LifeCycleObserver,
    ServiceOrProviderClass,
} from "@loopback/core";
import {CommandHistoryBindings} from "./keys";
import {CommandHistoryCleanupObserver} from "./observers";
import {CommandHistoryBroadcaster} from "./services";

@injectable({tags: {[ContextTags.KEY]: CommandHistoryBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class CommandHistoryComponent implements Component {
    lifeCycleObservers?: Constructor<LifeCycleObserver>[] = [CommandHistoryCleanupObserver];
    services?: ServiceOrProviderClass[] = [CommandHistoryBroadcaster];
}
