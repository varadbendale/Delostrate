We start with the logs first. In Delos, the main idea is to have logs interconnected in a single way, pretty much like a linked list. So first, we need to get the logs ready.We start by defining the errors, as Go provides a good way of handling them. There are four types here. First, if the log is sealed, we cannot read it or do anything with it. That's one error. Then, if something is requested but hasn't been written yet, that's another error. And if some unknown operation is requested, that is also an error.Now, about the last one, `ErrTrimmed`. If some issue comes up, the `stopped` variable is set to a particular point. Anything beyond that point will not be taken into consideration. It's basically a stopping point, and if that is activated, this error will be shown.

Moving in that direction, let's look at the `Notebook` struct itself. First, we have the mutex (locks), then the position of the notebook, which tells us exactly where the new stuff needs to be appended. Then comes `stopped`, which I covered earlier. After that, we have the data, which is converted into a blob and then stored, so everything is in bytes. Finally, we have `sealed`, which we also covered earlier.

Now, there are five operations:
1\. **Append:** If the log is sealed, we give an error. Otherwise, the data should be appended to it.
2\. **CheckTail:** This tells us how much the log is filled. That's pretty much it.
3\. **ReadNext:** The next entries need to be read. If the position is less than the point where it is stopped, nothing should be read, and it gets blocked. Otherwise, it runs normally. Even if the position goes beyond the full length of the log, that is still an invalid case.
4\. **Seal:** The log needs to be sealed. We just turn the flag on, and we're done.
5\. **PrefixTrim:** If we have to bring the log back to the point where it was stopped, we simply do that. Otherwise, if the length is already shorter or the same, there is nothing to do, and we move forward.

Now, onto the blob part. Whatever we get, whatever commands are given, like `INSERT INTO table VALUES (...)`, need to be converted into a blob in a specific way.
All the stuff should consist of the datatype, the space required, and then the actual values. All of this needs to be arranged properly, along with the table name. These values are converted into numbers, encoded, and then put together in the blob.
Similarly, when we need to read them back, we decode the numbers into their original values. We also need to handle all the edge cases and errors.
For the most part, there are just two errors here. The first is `ErrBadBlob`, which handles cases where something is extremely wrong with the blob itself. The second is `ErrBadType`, which comes up when the datatype is simply wrong.
