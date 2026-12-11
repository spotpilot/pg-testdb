# Runs PostgreSQL, the command after "$1", until the test process that
# started this script exits. The test process holds the only writer of our
# stdin, so its exit is EOF here. Then stop PostgreSQL and remove "$1".
# Exits early, with PostgreSQL, if PostgreSQL stops by itself.
dir=$1
shift
exec 3<&0 </dev/null
"$@" 3<&- &
pid=$!
# An asynchronous list's stdin is /dev/null, hence fd 3. The directory
# exists for as long as PostgreSQL runs.
{
	cat <&3 >/dev/null
	[ -d "$dir" ] && kill -INT "$pid" 2>/dev/null
	tries=0
	while [ -d "$dir" ] && [ "$tries" -lt 100 ]; do
		sleep 0.1
		tries=$((tries + 1))
	done
	[ -d "$dir" ] && kill -KILL "$pid" 2>/dev/null
} &
exec 3<&-
wait "$pid"
rm -rf "$dir"
