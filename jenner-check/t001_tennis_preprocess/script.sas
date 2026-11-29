/*ATP Tennis data preprocessing*/ 
options symbolgen mlogic mprint; 

**Import filtered, minorly pre processed raw data to continue preprocessing; 
proc import out=tennis datafile=tg dbms=csv replace; guessingrows=3000; 


data tennis;
	set tennis;
	**Assign tournament weight based on series; 
	if series in ('International', 'ATP250') then tourney_weight=250;
	else if series in ('International Gold', 'ATP500') then tourney_weight=500;
	else if series in ('Masters', 'Masters 1000') then tourney_weight=1000;
	else if series in ('Grand Slam', 'Masters Cup') then tourney_weight=1500; 

	if winner=player_1 then loser=player_2;
	else if winner=player_2 then loser=player_1; 

	**Calculate games won over games lost; 
	set1=scan(score,1,' '); 
	set2=scan(score,2,' '); 
	set3=scan(score,3,' ');
	set4=scan(score,4,' '); 
	set5=scan(score,5,' '); 
	
	if set3=' ' then set3='0-0';
	if set4=' ' then set4='0-0';
	if set5=' ' then set5='0-0'; 

	gameswon_1=input(scan(set1,1,'-'), best.) + input(scan(set2,1,'-'), best.) + input(scan(set3,1,'-'), best.) + input(scan(set4,1,'-'), best.) + input(scan(set5,1,'-'), best.);
	gameslost_1=input(scan(set1,-1,'-'), best.) + input(scan(set2,-1,'-'), best.) + input(scan(set3,-1,'-'), best.) + input(scan(set4,-1,'-'), best.) + input(scan(set5,-1,'-'), best.);
	gameswon_2=input(scan(set1,-1,'-'), best.) + input(scan(set2,-1,'-'), best.) + input(scan(set3,-1,'-'), best.) + input(scan(set4,-1,'-'), best.) + input(scan(set5,-1,'-'), best.);
	gameslost_2=input(scan(set1,1,'-'), best.) + input(scan(set2,1,'-'), best.) + input(scan(set3,1,'-'), best.) + input(scan(set4,1,'-'), best.) + input(scan(set5,1,'-'), best.);

	game_ratio_1=round(gameswon_1/gameslost_1,0.001); 
	game_ratio_2=round(gameswon_2/gameslost_2,0.001); 

	if game_ratio_1=. then game_ratio_1=gameswon_1;
	if game_ratio_2=. then game_ratio_2=gameswon_2; 

	drop set1 set2 set3 set4 set5; 
run; 

proc sort data=tennis;
	by date round court surface series tournament tourney_weight winner loser game_ratio_1 game_ratio_2 rank_1 rank_2 pts_1 pts_2 odd_1 odd_2;
run; 

**Transpose data; 
proc transpose data=tennis out=tennis_trans;
	by date round court surface series tournament tourney_weight winner loser game_ratio_1 game_ratio_2 rank_1 rank_2 pts_1 pts_2 odd_1 odd_2;
	var player_1 player_2;
run; 

data tennis_trans;
	set tennis_trans (rename=(_NAME_=player_num col1=player));
	**One variable for each demographic; 
	if player in ('Federer R.','Nadal R.','Djokovic N.'); 
	if player_num='Player_1' then do;
		game_ratio=game_ratio_1; rank=rank_1; points=pts_1; odds=odd_1; 
	end; 
	else if player_num='Player_2' then do;
		game_ratio=game_ratio_2; rank=rank_2; points=pts_2; odds=odd_2; 
	end; 

	**Retrieve year and week number from date of match; 
	year = year(date); 
	week = week(date, 'w'); 
run; 

**Fix two date errors;
**1. China Open 2013 has dates as 2012; 
proc sort data=tennis_trans;
	by year tournament player round; 
run; 

proc freq data=tennis_trans;
	tables year*tournament*player*round/out=tourneycount noprint;
run;

data tourneycount;
	set tourneycount;
	if count gt 1 and round ne 'Round Robin';
run; 

proc sort data=tourneycount;
	by year tournament player round;
run; 

data tennis_trans;
	merge tennis_trans tourneycount;
	by year tournament player round;
run; 
	
data tennis_trans;
	set tennis_trans;
	if count ne . and points=11120 then do;
		corr_date=mdy(month(date), day(date), 2013); 
	end; 
	else do;
		corr_date=mdy(month(date), day(date), year(date));
	end;
	**Sony Ericsson final is wrong month in 2017; 
	if player in ('Nadal R.','Federer R.') and year=2017 and tournament='Sony Ericsson Open' and month(date) lt 3 then do;
		corr_date=mdy(04, day(date), year(date)); 
	end; 
	format corr_date mmddyy10.;
	year = year(corr_date);
	week = week(corr_date, 'v'); 
	drop count percent;
run;

proc sort data=tennis_trans;
	by year week;
run; 

**Export preprocessed raw data for first set of visuals; 
proc export data=tennis_trans outfile="tennis_final1.csv" dbms=csv replace; run; 
