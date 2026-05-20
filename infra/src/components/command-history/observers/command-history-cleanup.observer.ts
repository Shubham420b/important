import {BindingScope, ContextTags, LifeCycleObserver, lifeCycleObserver} from "@loopback/core";
import {repository} from "@loopback/repository";
import {BaseLogger} from "../../../logging";
import {CommandHistoryRepository} from "../../../repositories";
import {CommandHistoryBindings} from '../keys';
import {COMMAND_HISTORY_TIMEOUT_MS} from '../../../utils/error';

@lifeCycleObserver('server', {
    tags: {[ContextTags.KEY]: CommandHistoryBindings.CLEANUP_OBSERVER},
    scope: BindingScope.SINGLETON,
})
export class CommandHistoryCleanupObserver extends BaseLogger implements LifeCycleObserver {
    private timeoutThresholdMs: number;

    constructor(
        @repository(CommandHistoryRepository)
        private commandHistoryRepository: CommandHistoryRepository,
    ) {
        super({method: 'cmd-history-cleanup', identifier: 'command-history-cleanup'});
        this.timeoutThresholdMs = COMMAND_HISTORY_TIMEOUT_MS;
    }

    async start(): Promise<void> {
        let startDate = new Date().toISOString();
        this.info(`Starting command history cleanup. start Date: ${startDate}, Timeout threshold: ${this.timeoutThresholdMs}ms`);
        setTimeout(async () => {
            this.info('Initial command history cleanup starting now...');
            await this.cleanupStuckCommands(startDate);
        },this.timeoutThresholdMs);
    }

    private async cleanupStuckCommands(startDate?: string): Promise<void> {
        try {
            const result = await this.commandHistoryRepository.updateAll(
                {
                    status: 'ABORTED',
                    completedAt: new Date().toISOString(),
                },
                {
                    status: 'IN_PROGRESS',
                    executedAt: {lt: startDate},
                }
            );
            if (result.count > 0) {
                this.info(`cleanupStuckCommands: Marked ${result.count} stuck IN_PROGRESS commands as ABORTED`);
            } else {
                this.debug('cleanupStuckCommands: No stuck commands found.');
            }
        } catch (err) {
            this.error('cleanupStuckCommands: Error cleaning up stuck commands:', err);
        }
    }
}
