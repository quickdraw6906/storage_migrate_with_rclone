#!/bin/bash

rclone copy --dest-after copy_filelog.log --differ copy_differ.log --check-first --no-update-dir-modtime --no-update-modtime -M -P -v -v--error copy_errorlog.log --cache-chunk-total-size 100Gi --cache-tmp-upload-path tmp --cache-workers 10 --multi-thread-streams 10 -u --files-from ./files.txt dropbox:/ drive:/ | tee dropbox__drive.log


rclone copy --check-first --no-update-dir-modtime --no-update-modtime -M -P -v -v--error copy_errorlog.log --cache-chunk-total-size 100Gi --cache-tmp-upload-path tmp --cache-workers 10 --multi-thread-streams 10 -u --files-from ./files.txt dropbox:/ drive:/ | tee dropbox__drive.log