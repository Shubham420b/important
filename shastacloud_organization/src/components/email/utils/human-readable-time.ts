export function humanReadableTimeDiff(date: Date) {
    const fixedDate: any = new Date(date);
    const now: any = new Date();
    const diff = now - fixedDate;
    if (Math.floor(diff / (24 * 60 * 60 * 1000)) == 1)
        return (Math.floor(diff / (24 * 60 * 60 * 1000))) + " Day Ago"
    if (Math.floor(diff / (24 * 60 * 60 * 1000)) > 1)
        return (Math.floor(diff / (24 * 60 * 60 * 1000))) + " Days Ago"
    if (Math.floor(diff / (60 * 60 * 1000)) == 1)
        return (Math.floor(diff / (60 * 60 * 1000))) + " Hour Ago"
    if (Math.floor(diff / (60 * 60 * 1000)) > 1)
        return (Math.floor(diff / (60 * 60 * 1000))) + " Hours Ago"
    if (Math.floor(diff / (60 * 1000)) == 1)
        return (Math.floor(diff / (60 * 1000))) + " Minute Ago"
    if (Math.floor(diff / (60 * 1000)) > 1)
        return (Math.floor(diff / (60 * 1000))) + " Minutes Ago"

    return "Few Seconds Ago"
}