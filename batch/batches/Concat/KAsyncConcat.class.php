<?php
/**
 * This worker concatenate several files into a single file
 *
 * @package Scheduler
 * @subpackage Conversion
 */
class KAsyncConcat extends KJobHandlerWorker
{
	const LiveChunkDuration = 900000;	// msec (15*60*1000);
	const MaxChunkDelta 	= 150;		// msec
	const CONCAT_METHOD_FILE 	= "raw";
	const CONCAT_METHOD_FFMPEG 	= "ffmpeg";

	/**
	 * @var string
	 */
	protected $localTempPath;

	/**
	 * @var string
	 */
	protected $sharedTempPath;
	
	/**
	 * @var string
	 */
	protected $concatMethod;

	/**
	 * (non-PHPdoc)
	 * @see KBatchBase::getJobType()
	 */
	protected function getJobType()
	{
		return KalturaBatchJobType::CONCAT;
	}
	
	public static function getType()
	{
		return KalturaBatchJobType::CONCAT;
	}

	/* (non-PHPdoc)
	 * @see KJobHandlerWorker::run()
	 */
	public function run($jobs = null)
	{
		// creates a temp file path
		$this->localTempPath = self::$taskConfig->params->localTempPath;
		$this->sharedTempPath = self::$taskConfig->params->sharedTempPath;
		$this->concatMethod = isset(self::$taskConfig->params->concatMethod) ? self::$taskConfig->params->concatMethod : self::CONCAT_METHOD_FFMPEG;
	
		$res = self::createDir( $this->localTempPath );
		if ( !$res )
		{
			KalturaLog::err( "Cannot continue conversion without temp local directory");
			return null;
		}
		$res = self::createDir( $this->sharedTempPath );
		if ( !$res )
		{
			KalturaLog::err( "Cannot continue conversion without temp shared directory");
			return null;
		}
		
		return parent::run($jobs);
	}
	
	/**
	 * (non-PHPdoc)
	 * @see KJobHandlerWorker::exec()
	 */
	protected function exec(KalturaBatchJob $job)
	{
		return $this->concat($job, $job->data);
	}

	protected function getBatchJobFiles(KalturaBatchJob $job)
	{
		$files = array();
		$jobData = $job->data;
		$fileName = "{$job->entryId}_{$jobData->flavorAssetId}.mp4";
		$files[] = $this->localTempPath . DIRECTORY_SEPARATOR . $fileName;
		$files[] = $this->sharedTempPath . DIRECTORY_SEPARATOR . $fileName;
		foreach($jobData->srcFiles as $srcFile)
		{
			$files[] = $srcFile->value;
		}

		return $files;
	}

	protected function concat(KalturaBatchJob $job, KalturaConcatJobData $data)
	{
		$this->updateJob($job, "Files concatenation started", KalturaBatchJobStatus::PROCESSING);
		$ffmpegBin = KBatchBase::$taskConfig->params->ffmpegCmd;
		$ffprobeBin = isset(KBatchBase::$taskConfig->params->ffprobeCmd)? KBatchBase::$taskConfig->params->ffprobeCmd: "ffprobe";
		$mediaInfoBin = isset(KBatchBase::$taskConfig->params->mediaInfoCmd)? KBatchBase::$taskConfig->params->mediaInfoCmd: "mediainfo";
		$fileName = "{$job->entryId}_{$data->flavorAssetId}.mp4";
		$localTempFilePath = $this->localTempPath . DIRECTORY_SEPARATOR . $fileName;
		$sharedTempFilePath = $data->destFilePath ? $data->destFilePath.".mp4" : $this->sharedTempPath . DIRECTORY_SEPARATOR . $fileName;

		$srcFiles = array();
		foreach($data->srcFiles as $srcFile)
		{
			/* @var $srcFile KalturaString */
			$srcFiles[] = $srcFile->value;
		}

		$attemptNum = 1;
		$totalAttempts = isset(KBatchBase::$taskConfig->params->totalAttempts) ? KBatchBase::$taskConfig->params->totalAttempts : 3;

		do
		{
			KalturaLog::info('Concat attempt ' . $attemptNum . ' out of: ' . $totalAttempts);
			$result = $this->concatFiles($ffmpegBin, $ffprobeBin, $srcFiles, $localTempFilePath, $data->offset, $data->duration, $data->shouldSort, $attemptNum);
			$attemptNum++;
		}
		while (!$result && $attemptNum <= $totalAttempts);

		if(! $result)
			return $this->closeJob($job, KalturaBatchJobErrorTypes::RUNTIME, null, "Failed to concat files", KalturaBatchJobStatus::FAILED);

		try
		{
			// get the concatenated duration
			$mediaInfoParser = new KMediaInfoMediaParser($localTempFilePath, $mediaInfoBin);
			$data->concatenatedDuration = $mediaInfoParser->getMediaInfo()->videoDuration;
		}
		catch(Exception $ex)
		{
			KalturaLog::warning('failed to get concatenatedDuration ' . print_r($ex));
		}

		return $this->moveFile($job, $data, $localTempFilePath, $sharedTempFilePath);
	}

	/**
	 * @param KalturaBatchJob $job
	 * @param KalturaConcatJobData $data
	 * @param string $localTempFilePath
	 * @param string $sharedTempFilePath
	 * @return KalturaBatchJob
	 */
	protected function moveFile(KalturaBatchJob $job, KalturaConcatJobData $data, $localTempFilePath, $sharedTempFilePath)
	{
		$this->updateJob($job, "Moving file from [$localTempFilePath] to [$sharedTempFilePath]", KalturaBatchJobStatus::MOVEFILE);
		
		kFile::moveFile($localTempFilePath, $sharedTempFilePath, true);
		clearstatcache();
		$fileSize = kFile::fileSize($sharedTempFilePath);

		$this->setFilePermissions($sharedTempFilePath);

		if(!$this->checkFileExists($sharedTempFilePath, $fileSize))
			return $this->closeJob($job, KalturaBatchJobErrorTypes::APP, KalturaBatchJobAppErrors::NFS_FILE_DOESNT_EXIST, 'File not moved correctly', KalturaBatchJobStatus::RETRY);
			
		$data->destFilePath = $sharedTempFilePath;
		return $this->closeJob($job, null, null, 'successfully moved file', KalturaBatchJobStatus::FINISHED, $data);
	}

	/**
	 *
	 * @param unknown_type $ffmpegBin
	 * @param unknown_type $ffprobeBin
	 * @param array $filesArr
	 * @param unknown_type $outFilename
	 * @param unknown_type $clipStart
	 * @param unknown_type $clipDuration
	 * @param bool $shouldSort
	 * @param integer $attempt
	 * @return boolean
	 * @throws kApplicativeException
	 */
	protected function concatFiles($ffmpegBin, $ffprobeBin, array $filesArr, $outFilename, $clipStart = null, $clipDuration = null, $shouldSort = true, $attempt = 1)
	{
		$fixLargeDeltaFlag = null;
		$chunkBr = null;
		$concatStr = null;
	
		/*
		 * Evaluate clipping arguments
		 */
		$clipStr = null;
		if(isset($clipStart))
			$clipStr = "-ss $clipStart";
		if(isset($clipDuration))
			$clipStr.= " -t $clipDuration";
		if ($shouldSort)
		{
			sort($filesArr);
		}
		$filesArrCnt = count($filesArr);
		$i=0;
		$mi = null;
		foreach($filesArr as $fileName) {
			$i++;
				/*
				 * Get chunk file media-info
				 */
			$ffParser = new KFFMpegMediaParser($fileName, $ffmpegBin, $ffprobeBin);
			$mi = null;
			try {
				$mi = $ffParser->getMediaInfo();
			}
			catch(Exception $ex) {
				KalturaLog::log(print_r($ex,1));
			}
				/*
				 * Calculate chunk-br for the cliping flow
				 */
			if(isset($clipStr)) {
				if(isset($mi->containerBitRate) && $mi->containerBitRate>0)
					$chunkBr+= $mi->containerBitRate;
				else if(isset($mi->videoBitRate) && $mi->videoBitRate>0)
					$chunkBr+= $mi->videoBitRate;
				else if(isset($mi->audioBitRate) && $mi->audioBitRate>0)
					$chunkBr+= $mi->audioBitRate;
			}
			
				/* 
				 * ##############
				 * ############## DISABLE the 'small-distortion-fix' code
				 * ############## There were cases when the the 'fix' cuased another distortion
				 * ############## Hopefully WWZ fixed their chunks generation procedure in 4.1.2
				 * ############## If it does - all this code/remark should be removed,
				 * ############## otherwise (in case that the fix will still be required) - it should be enhanced.
				 * ############## 
				 * Evaluate chunk duration for drift validation
				 * - only one duration anomaly is required to set the drift fix flag, no need to check following chunk files
				 *
			if(!isset($fixLargeDeltaFlag)) {
				if(isset($mi->containerDuration) && $mi->containerDuration>0)
					$duration = $mi->containerDuration;
				else if(isset($mi->videoDuration) && $mi->videoDuration>0)
					$duration = $mi->videoDuration;
				else if(isset($mi->audioDuration) && $mi->audioDuration>0)
					$duration = $mi->audioDuration;
				else
					$duration = 0;

				if($duration>0){
					 *
					 * If the duration is too small - stop/start flow, don't fix 
					 *
					if(KAsyncConcat::LiveChunkDuration-$duration>30000){
						$fixLargeDeltaFlag = false;
					}
					else if(abs($duration-KAsyncConcat::LiveChunkDuration)>KAsyncConcat::MaxChunkDelta){
						$fixLargeDeltaFlag = true;
					}
				}
				KalturaLog::log("Chunk duration($duration), Wowza chunk setting(".KAsyncConcat::LiveChunkDuration."),max-allowed-delta(".KAsyncConcat::MaxChunkDelta."),fixLargeDeltaFlag($fixLargeDeltaFlag) ");
			}
				*/
		}
		
		$concatStr = $this->concatFilesArr($filesArr, $outFilename);
			/*
			 * For clip flow - set converion to x264,
			 * otherwise - just copy video
			 */
		if(isset($clipStr))	{
			$videoParamStr = "-c:v libx264";
			if(isset($chunkBr) && $chunkBr>0 && $filesArrCnt>0) {
				$chunkBr = round($chunkBr/$filesArrCnt);
				$videoParamStr.= " -b:v $chunkBr" . "k";
			}
			$videoParamStr.= " -subq 7 -qcomp 0.6 -qmin 10 -qmax 50 -qdiff 4 -bf 16 -coder 1 -refs 6 -x264opts b-pyramid:weightb:mixed-refs:8x8dct:no-fast-pskip=0 -vprofile high  -pix_fmt yuv420p -threads 4";
		}
		else
			$videoParamStr = "-c:v copy";
		
		if (isset($mi->videoFormat) || isset($mi->videoCodecId) || isset($mi->videoDuration) || isset($mi->videoBitRate))
			$videoParamStr.= " -map v ";

			/*
			 * If no audio - skip.
			 * For AAC source - copy audio,
			 * otherwise - convert to AAC
			 */
		$audioParamStr = null;
		if(isset($mi->audioFormat) || isset($mi->audioCodecId) || isset($mi->audioDuration) || isset($mi->audioBitRate)) {
			if(isset($mi->audioFormat) && $mi->audioFormat=="aac")
				$audioParamStr = "-c:a copy";
			else
				$audioParamStr = "-c:a libfdk_aac";
			$audioParamStr.= " -bsf:a aac_adtstoasc";
			$audioParamStr.= " -map a ";
		}

		$probeSizeAndAnalyzeDurationStr = self::getProbeSizeAndAnalyzeDuration($attempt);
			/*
			 * ##############
			 * ############## DISABLE the 'small-distortion-fix' code, see above
			 * ##############
			 * For fix-durtion-delta flow - split the input concat to separate video and audio streams,
			 * otherwise - normal single input
			 *
		if($fixLargeDeltaFlag && $audioParamStr) {
			KalturaLog::log("Will attempt to fix the audio-video drift ");
			$cmdStr = "$ffmpegBin -probesize 15M -analyzeduration 25M -i $concateStr -probesize 15M -analyzeduration 25M -i $concateStr";
			$cmdStr.= " -map 0:v -map 1:a $videoParamStr $audioParamStr";
		}
		else */
		{
			$cmdStr = "$ffmpegBin ";
			if($this->concatMethod == self::CONCAT_METHOD_FFMPEG)
			{
				$cmdStr .= "-protocol_whitelist \"concat,file,subfile,https,http,tls,tcp,file\" ";
			}
			
			$cmdStr .= "$probeSizeAndAnalyzeDurationStr -i $concatStr $videoParamStr $audioParamStr";
		}
		$cmdStr .= " $clipStr -f mp4 -y $outFilename 2>&1";
	
		KalturaLog::debug("Executing [$cmdStr]");
		$output = system($cmdStr, $rv);
		
		if($this->concatMethod == self::CONCAT_METHOD_FILE && kFile::checkFileExists($concatStr))
		{
			kFile::unlink($concatStr);
		}
		
		/*
		 * Fix accumulated audio encoder delay (AAC priming samples).
		 * Each AAC transcoding adds ~48msec of silence at the beginning of the audio.
		 * After multiple transcodings (clip, stitch, convert), this accumulates
		 * to a noticeable lip-sync delay (150-200msec becomes visible).
		 * Detect and trim the excess silence by comparing source vs output.
		 */
		if($rv == 0 && isset($audioParamStr) && count($filesArr) > 0)
		{
			$fixEncoderDelay = !isset(KBatchBase::$taskConfig->params->fixAudioEncoderDelay) || KBatchBase::$taskConfig->params->fixAudioEncoderDelay;
			if($fixEncoderDelay)
			{
				$this->fixAudioEncoderDelay($ffmpegBin, $filesArr[0], $outFilename);
			}
		}
		
		return ($rv == 0) ? true : false;
	}
	
	/**
	 * Detect and fix accumulated audio encoder delay (AAC priming samples)
	 * that causes lip-sync issues after multiple transcodings.
	 * Each AAC transcoding adds ~48msec of silence at the start.
	 * This method detects the excess by comparing the first silence duration
	 * in the source file vs the concat output, and trims the difference.
	 *
	 * @param string $ffmpegBin Path to ffmpeg binary
	 * @param string $firstSourceFile Path to the first source file (reference)
	 * @param string $outFilename Path to the concatenated output file
	 * @return bool true if fix was applied
	 */
	protected function fixAudioEncoderDelay($ffmpegBin, $firstSourceFile, $outFilename)
	{
		$minDelayThreshold = 0.020; // 20msec - below this is imperceptible
		$maxDelayThreshold = 0.500; // 500msec - above this is likely a different issue
		$noiseLevel = '-30dB';
		$minSilenceDuration = 0.01; // 10msec minimum silence block to detect
		
		$sourceFirstSilenceEnd = $this->detectFirstSilenceEnd($ffmpegBin, $firstSourceFile, $noiseLevel, $minSilenceDuration);
		if($sourceFirstSilenceEnd === null)
		{
			KalturaLog::info("fixAudioEncoderDelay: No silence detected in source [$firstSourceFile], skipping");
			return false;
		}
		
		$outputFirstSilenceEnd = $this->detectFirstSilenceEnd($ffmpegBin, $outFilename, $noiseLevel, $minSilenceDuration);
		if($outputFirstSilenceEnd === null)
		{
			KalturaLog::info("fixAudioEncoderDelay: No silence detected in output [$outFilename], skipping");
			return false;
		}
		
		$excessDelay = $outputFirstSilenceEnd - $sourceFirstSilenceEnd;
		KalturaLog::info("fixAudioEncoderDelay: source silence end [$sourceFirstSilenceEnd], output silence end [$outputFirstSilenceEnd], excess delay [$excessDelay]");
		
		if($excessDelay < $minDelayThreshold)
		{
			KalturaLog::info("fixAudioEncoderDelay: Excess [$excessDelay] below threshold [$minDelayThreshold], skipping");
			return false;
		}
		
		if($excessDelay > $maxDelayThreshold)
		{
			KalturaLog::warning("fixAudioEncoderDelay: Excess [$excessDelay] above max threshold [$maxDelayThreshold], skipping");
			return false;
		}
		
		return $this->trimAudioEncoderDelay($ffmpegBin, $outFilename, $sourceFirstSilenceEnd, $outputFirstSilenceEnd);
	}
	
	/**
	 * Detect the end time of the first silence block in a media file
	 * using ffmpeg silencedetect filter.
	 *
	 * @param string $ffmpegBin Path to ffmpeg binary
	 * @param string $filePath Path to the media file
	 * @param string $noiseLevel Noise threshold for silence detection (e.g. '-30dB')
	 * @param float $minDuration Minimum silence duration to detect (seconds)
	 * @return float|null First silence end time in seconds, or null if not detected
	 */
	protected function detectFirstSilenceEnd($ffmpegBin, $filePath, $noiseLevel = '-30dB', $minDuration = 0.01)
	{
		$filePath = kFile::realPath($filePath);
		// Only analyze the first 30 seconds to keep detection fast
		$cmdStr = "$ffmpegBin -t 30 -i \"$filePath\" -af silencedetect=noise=$noiseLevel:d=$minDuration -vn -f null - 2>&1";
		
		KalturaLog::debug("detectFirstSilenceEnd: cmd [$cmdStr]");
		exec($cmdStr, $outputArr, $rv);
		
		if($rv != 0)
		{
			KalturaLog::warning("detectFirstSilenceEnd: command failed rv [$rv] for [$filePath]");
			return null;
		}
		
		// Find the first silence_end in the output
		foreach($outputArr as $line)
		{
			if(preg_match('/silence_end:\s*([\d.]+)/', $line, $matches))
			{
				$silenceEnd = floatval($matches[1]);
				KalturaLog::info("detectFirstSilenceEnd: first silence end [$silenceEnd] in [$filePath]");
				return $silenceEnd;
			}
		}
		
		KalturaLog::info("detectFirstSilenceEnd: no silence_end found in output for [$filePath]");
		return null;
	}
	
	/**
	 * Trim accumulated audio encoder delay from the output file.
	 * Removes the excess silence between sourceEnd and outputEnd from the audio track,
	 * keeping the video track unchanged (copy).
	 *
	 * @param string $ffmpegBin Path to ffmpeg binary
	 * @param string $outFilename Path to the output file (will be replaced in-place)
	 * @param float $sourceFirstSilenceEnd Reference silence end from source
	 * @param float $outputFirstSilenceEnd Actual silence end in the output (longer due to encoder delay)
	 * @return bool true if successfully trimmed
	 */
	protected function trimAudioEncoderDelay($ffmpegBin, $outFilename, $sourceFirstSilenceEnd, $outputFirstSilenceEnd)
	{
		$outFilename = kFile::realPath($outFilename);
		$tempFixedFile = $outFilename . ".audiofixed.mp4";
		
		/*
		 * Build a filter that:
		 * 1. Takes audio from 0 to sourceFirstSilenceEnd (original silence)
		 * 2. Skips the encoder-added silence (sourceFirstSilenceEnd to outputFirstSilenceEnd)
		 * 3. Takes the rest of the audio from outputFirstSilenceEnd onwards
		 * 4. Concatenates the two parts
		 */
		$filterComplex = "[0:a]atrim=start=0:end=$sourceFirstSilenceEnd,asetpts=PTS-STARTPTS[a1];"
			. "[0:a]atrim=start=$outputFirstSilenceEnd,asetpts=PTS-STARTPTS[a2];"
			. "[a1][a2]concat=n=2:v=0:a=1[outa]";
		
		$cmdStr = "$ffmpegBin -i \"$outFilename\" "
			. "-filter_complex \"$filterComplex\" "
			. "-map \"[outa]\" -map 0:v -c:v copy -c:a aac "
			. "-avoid_negative_ts make_zero "
			. "-y \"$tempFixedFile\" 2>&1";
		
		KalturaLog::info("trimAudioEncoderDelay: cmd [$cmdStr]");
		$output = system($cmdStr, $rv);
		
		if($rv != 0)
		{
			KalturaLog::warning("trimAudioEncoderDelay: fix command failed rv [$rv]");
			if(kFile::checkFileExists($tempFixedFile))
			{
				kFile::unlink($tempFixedFile);
			}
			return false;
		}
		
		if(!kFile::checkFileExists($tempFixedFile) || kFile::fileSize($tempFixedFile) == 0)
		{
			KalturaLog::warning("trimAudioEncoderDelay: fixed file missing or empty");
			return false;
		}
		
		// Replace original output with the fixed version
		kFile::moveFile($tempFixedFile, $outFilename, true);
		KalturaLog::info("trimAudioEncoderDelay: Successfully fixed audio encoder delay");
		return true;
	}
	
	protected function concatFilesArr($filesArr, $outFileName)
	{
		if($this->concatMethod == self::CONCAT_METHOD_FILE)
		{
			$mergedOutFileName = $outFileName.".merged";
			$rv = $this->mergeFiles($filesArr, $mergedOutFileName);
			return $rv ? $mergedOutFileName : null;
		}
		
		$i = 0;
		$concatStr = null;
		$filesArrCnt = count($filesArr);
		foreach($filesArr as $fileName)
		{
			$i++;
			$fileName = kFile::realPath($fileName);
			/*
			 * On last chunk file -
			 * - no duration delta validity tests
			 * - pack the final concat string and finish the loop
			 */
			if($i==$filesArrCnt)
			{
				$concatStr = "concat:\"$concatStr$fileName\"";
				break;
			}
			else {
				$concatStr.= "$fileName|";
			}
		}
		
		return $concatStr;
	}
	
	protected function mergeFiles($filesArr, $outFileName)
	{
		stream_wrapper_restore('http');
		stream_wrapper_restore('https');
		
		$rv = true;
		$concatenatedFileSize = 0;
		$oFh = fopen($outFileName,"wb");
		if($oFh===false)
		{
			return false;
		}
		
		foreach($filesArr as $file) {
			$retries = 3;
			$concatFileSuccess = false;
			$fileSize = kFile::fileSize($file);
			
			while($retries > 0)
			{
				$bytesWritten = self::appendFile($oFh, $file, 10000000, $fileSize);
				if($bytesWritten !== false)
				{
					$concatenatedFileSize += $bytesWritten;
					$concatFileSuccess = true;
					break;
				}
				
				$retries--;
				fseek($oFh, $concatenatedFileSize, SEEK_SET);
				KalturaLog::debug("Failed to download [$file], rfs [$remoteFileSize], ofs [$bytesWritten], retries left [$retries]");
				sleep(rand(1,3));
			}
			
			if(!$concatFileSuccess)
			{
				KalturaLog::debug("Failed to build merged file, Convert will fail, bytes fetched [$concatenatedFileSize]");
				$rv = false;
				break;
			}
		}
		fclose($oFh);
		
		stream_wrapper_unregister('https');
		stream_wrapper_unregister('http');
		
		return $rv;
	}
	
	protected static function appendFile($fhd, $fileName, $rdSz=10000000, $expectedFileSize = null)
	{
		$fileName = kFile::realPath($fileName);
		if(($ifhd = fopen($fileName,"rb"))===false)
		{
			return false;
		}
		
		$wrSz=0;
		while(!feof($ifhd))
		{
			$iBuf = fread($ifhd, $rdSz);
			if($iBuf === false)
			{
				return false;
			}
			if(($sz = fwrite($fhd, $iBuf, $rdSz))===false)
			{
				return false;
			}
			
			$wrSz += $sz;
		}
		
		fclose($ifhd);
		KalturaLog::log("sz:$wrSz ex: $expectedFileSize ".$fileName);
		
		if($expectedFileSize && $expectedFileSize != $wrSz)
		{
			return false;
		}
		
		return $wrSz;
	}

	/**
	 * @param $attempt
	 * @return string
	 */
	protected static function getProbeSizeAndAnalyzeDuration($attempt)
	{
		switch ($attempt)
		{
			case 1:
				$probeSize = 15;
				$analyzeDuration = 25;
				break;
			case 2:
				$probeSize = 50;
				$analyzeDuration = 100;
				break;
			case 3:
				$probeSize = 75;
				$analyzeDuration = 150;
				break;
			case 4:
				$probeSize = 100;
				$analyzeDuration = 200;
				break;
			case 5:
				$probeSize = 125;
				$analyzeDuration = 250;
				break;
			default:
				$probeSize = 150;
				$analyzeDuration = 300;
		}
		$probeSizeStr = '-probesize ' . $probeSize . 'M';
		$analyzeDurationStr = '-analyzeduration ' . $analyzeDuration . 'M';
		return $probeSizeStr . ' ' . $analyzeDurationStr;
	}
}
