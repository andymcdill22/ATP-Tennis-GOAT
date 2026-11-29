/* cap input rows for the captured run */
options obs=100;

/* sample rows from this repo's Data/*.csv, written to the work area so the script's proc import reads them */
filename tg temp;
data _null_;
  file tg;
  infile datalines truncover;
  input;
  put _infile_;
datalines;
Tournament,Date,Series,Court,Surface,Round,Best of,Player_1,Player_2,Winner,Rank_1,Rank_2,Pts_1,Pts_2,Odd_1,Odd_2,Score
Qatar Exxon Mobil Open,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Schoorel T.,Federer R.,Federer R.,168,2,319,9145,21.0,1.01,6-7 3-6
Qatar Exxon Mobil Open,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Nadal R.,Beck K.,Nadal R.,1,103,12450,549,1.005,21.0,6-3 6-0
Qatar Exxon Mobil Open,2011-01-05,ATP250,Outdoor,Hard,2nd Round,3,Chiudinelli M.,Federer R.,Federer R.,117,2,485,9145,13.0,1.01,6-7 5-7
Qatar Exxon Mobil Open,2011-01-05,ATP250,Outdoor,Hard,2nd Round,3,Nadal R.,Lacko L.,Nadal R.,1,89,12450,578,1.01,15.0,7-6 0-6 6-3
Qatar Exxon Mobil Open,2011-01-06,ATP250,Outdoor,Hard,Quarterfinals,3,Troicki V.,Federer R.,Federer R.,28,2,1430,9145,5.0,1.14,2-6 2-6
Qatar Exxon Mobil Open,2011-01-06,ATP250,Outdoor,Hard,Quarterfinals,3,Nadal R.,Gulbis E.,Nadal R.,1,24,12450,1505,1.28,3.5,7-6 6-3
Qatar Exxon Mobil Open,2011-01-07,ATP250,Outdoor,Hard,Semifinals,3,Tsonga J.W.,Federer R.,Federer R.,13,2,2345,9145,6.5,1.1,3-6 6-7
Qatar Exxon Mobil Open,2011-01-08,ATP250,Outdoor,Hard,The Final,3,Davydenko N.,Federer R.,Federer R.,22,2,1655,9145,4.33,1.22,3-6 4-6
Australian Open,2011-01-17,Grand Slam,Outdoor,Hard,1st Round,5,Federer R.,Lacko L.,Federer R.,2,97,9245,553,1.01,21.0,6-1 6-1 6-3
Australian Open,2011-01-17,Grand Slam,Outdoor,Hard,1st Round,5,Granollers M.,Djokovic N.,Djokovic N.,42,3,993,6240,15.0,1.01,1-6 3-6 1-6
Australian Open,2011-01-18,Grand Slam,Outdoor,Hard,1st Round,5,Nadal R.,Daniel M.,Nadal R.,1,93,12390,564,1.002,34.0,6-0 5-0
Australian Open,2011-01-19,Grand Slam,Outdoor,Hard,2nd Round,5,Federer R.,Simon G.,Federer R.,2,34,9245,1210,1.04,10.0,6-2 6-3 4-6 4-6 6-3
Australian Open,2011-01-19,Grand Slam,Outdoor,Hard,2nd Round,5,Dodig I.,Djokovic N.,Djokovic N.,81,3,606,6240,15.0,1.01,5-7 7-6 0-6 2-6
Australian Open,2011-01-20,Grand Slam,Outdoor,Hard,2nd Round,5,Sweeting R.,Nadal R.,Nadal R.,116,1,486,12390,21.0,1.005,2-6 1-6 1-6
Australian Open,2011-01-21,Grand Slam,Outdoor,Hard,3rd Round,5,Federer R.,Malisse X.,Federer R.,2,45,9245,956,1.01,15.0,6-3 6-3 6-1
Australian Open,2011-01-22,Grand Slam,Outdoor,Hard,3rd Round,5,Tomic B.,Nadal R.,Nadal R.,199,1,251,12390,21.0,1.005,2-6 5-7 3-6
Australian Open,2011-01-23,Grand Slam,Outdoor,Hard,4th Round,5,Robredo T.,Federer R.,Federer R.,52,2,890,9245,15.0,1.01,3-6 6-3 3-6 2-6
Australian Open,2011-01-23,Grand Slam,Outdoor,Hard,4th Round,5,Djokovic N.,Almagro N.,Djokovic N.,3,14,6240,2160,1.06,8.0,6-3 6-4 6-0
Australian Open,2011-01-24,Grand Slam,Outdoor,Hard,4th Round,5,Nadal R.,Cilic M.,Nadal R.,1,15,12390,2140,1.07,7.5,6-2 6-4 6-3
Australian Open,2011-01-25,Grand Slam,Outdoor,Hard,Quarterfinals,5,Wawrinka S.,Federer R.,Federer R.,19,2,1855,9245,4.0,1.25,1-6 3-6 3-6
Australian Open,2011-01-25,Grand Slam,Outdoor,Hard,Quarterfinals,5,Djokovic N.,Berdych T.,Djokovic N.,3,6,6240,3955,1.28,3.75,6-1 7-6 6-1
Australian Open,2011-01-27,Grand Slam,Outdoor,Hard,Semifinals,5,Djokovic N.,Federer R.,Djokovic N.,3,2,6240,9245,2.87,1.4,7-6 7-5 6-4
Australian Open,2011-01-30,Grand Slam,Outdoor,Hard,The Final,5,Murray A.,Djokovic N.,Djokovic N.,5,3,5760,6240,2.4,1.61,4-6 2-6 3-6
Dubai Tennis Championships,2011-02-22,ATP500,Outdoor,Hard,1st Round,3,Devvarman S.,Federer R.,Federer R.,79,2,612,7965,15.0,1.01,3-6 3-6
Dubai Tennis Championships,2011-02-22,ATP500,Outdoor,Hard,1st Round,3,Djokovic N.,Llodra M.,Djokovic N.,3,27,7880,1370,1.07,7.5,6-3 6-3
Dubai Tennis Championships,2011-02-23,ATP500,Outdoor,Hard,2nd Round,3,Granollers M.,Federer R.,Federer R.,53,2,933,7965,15.0,1.01,3-6 4-6
Dubai Tennis Championships,2011-02-23,ATP500,Outdoor,Hard,2nd Round,3,Djokovic N.,Lopez F.,Djokovic N.,3,41,7880,1060,1.04,10.0,6-3 2-6 6-4
Dubai Tennis Championships,2011-02-24,ATP500,Outdoor,Hard,Quarterfinals,3,Stakhovsky S.,Federer R.,Federer R.,43,2,1050,7965,12.0,1.02,3-6 4-6
Dubai Tennis Championships,2011-02-24,ATP500,Outdoor,Hard,Quarterfinals,3,Djokovic N.,Mayer F.,Djokovic N.,3,38,7880,1098,1.04,10.0,7-5 6-1
Dubai Tennis Championships,2011-02-25,ATP500,Outdoor,Hard,Semifinals,3,Gasquet R.,Federer R.,Federer R.,28,2,1360,7965,8.0,1.06,2-6 5-7
Dubai Tennis Championships,2011-02-25,ATP500,Outdoor,Hard,Semifinals,3,Djokovic N.,Berdych T.,Djokovic N.,3,7,7880,4270,1.16,4.5,6-7 6-2 4-2
Dubai Tennis Championships,2011-02-26,ATP500,Outdoor,Hard,The Final,3,Djokovic N.,Federer R.,Djokovic N.,3,2,7880,7965,2.5,1.53,6-3 6-3
BNP Paribas Open,2011-03-13,Masters 1000,Outdoor,Hard,2nd Round,3,De Voest R.,Nadal R.,Nadal R.,162,1,348,12390,21.0,1.005,0-6 2-6
BNP Paribas Open,2011-03-14,Masters 1000,Outdoor,Hard,3rd Round,3,Nadal R.,Sweeting R.,Nadal R.,1,105,12390,517,1.005,21.0,6-3 6-1
BNP Paribas Open,2011-03-14,Masters 1000,Outdoor,Hard,2nd Round,3,Golubev A.,Djokovic N.,Djokovic N.,39,3,1090,7800,11.0,1.03,0-6 4-6
BNP Paribas Open,2011-03-15,Masters 1000,Outdoor,Hard,3rd Round,3,Gulbis E.,Djokovic N.,Djokovic N.,34,3,1210,7800,8.0,1.06,0-6 1-6
BNP Paribas Open,2011-03-16,Masters 1000,Outdoor,Hard,4th Round,3,Troicki V.,Djokovic N.,Djokovic N.,18,3,1710,7800,7.0,1.08,0-6 1-6
BNP Paribas Open,2011-03-17,Masters 1000,Outdoor,Hard,4th Round,3,Nadal R.,Devvarman S.,Nadal R.,1,84,12390,585,1.01,13.0,7-5 6-4
BNP Paribas Open,2011-03-18,Masters 1000,Outdoor,Hard,Quarterfinals,3,Nadal R.,Karlovic I.,Nadal R.,1,239,12390,205,1.11,6.0,5-7 6-1 7-6
BNP Paribas Open,2011-03-19,Masters 1000,Outdoor,Hard,Semifinals,3,Del Potro J.M.,Nadal R.,Nadal R.,90,1,565,12390,2.62,1.5,4-6 4-6
Sony Ericsson Open,2011-03-27,Masters 1000,Outdoor,Hard,2nd Round,3,Nadal R.,Nishikori K.,Nadal R.,1,62,12630,812,1.03,11.0,6-4 6-4
Sony Ericsson Open,2011-03-28,Masters 1000,Outdoor,Hard,3rd Round,3,Lopez F.,Nadal R.,Nadal R.,41,1,1050,12630,10.0,1.04,3-6 3-6
;
run;

filename atp temp;
data _null_;
  file atp;
  infile datalines truncover;
  input;
  put _infile_;
datalines;
Tournament,Date,Series,Court,Surface,Round,Best of,Player_1,Player_2,Winner,Rank_1,Rank_2,Pts_1,Pts_2,Odd_1,Odd_2,Score
Brisbane International,2011-01-02,ATP250,Outdoor,Hard,1st Round,3,Petzschner P.,Lopez F.,Lopez F.,57,32,839,1300,2.37,1.53,4-6 6-7
Brisbane International,2011-01-02,ATP250,Outdoor,Hard,1st Round,3,Istomin D.,De Bakker T.,Istomin D.,40,43,1031,975,1.9,1.8,7-6 6-4
Brisbane International,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Sela D.,Berrer M.,Berrer M.,75,58,643,835,1.83,1.83,6-1 6-7 2-6
Brisbane International,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Kubot L.,Brands D.,Kubot L.,70,104,695,541,1.72,2.0,6-2 6-2
Brisbane International,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Tomic B.,Mayer F.,Mayer F.,208,37,239,1128,3.0,1.36,2-6 2-6
Brisbane International,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Giraldo S.,Simon G.,Giraldo S.,64,41,785,1005,3.5,1.28,6-2 6-3
Brisbane International,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Andreev I.,Dolgopolov O.,Dolgopolov O.,79,48,622,940,2.37,1.53,4-6 2-6
Brisbane International,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Roddick A.,Matosevic M.,Roddick A.,8,138,3665,398,1.06,8.0,6-3 6-2
Brisbane International,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Kamke T.,Stepanek R.,Stepanek R.,67,62,724,795,3.0,1.36,7-5 1-6 4-6
Brisbane International,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Becker B.,Verdasco F.,Becker B.,53,9,877,3240,3.0,1.36,6-1 6-7 6-3
Brisbane International,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Luczak P.,Anderson K.,Anderson K.,137,61,400,813,-1.0,-1.0,4-6 4-6
Brisbane International,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Berankis R.,Clement A.,Berankis R.,87,78,587,627,1.53,2.37,6-4 6-3
Brisbane International,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Mannarino A.,Fish M.,Fish M.,83,16,600,1991,4.0,1.22,1-6 4-6
Brisbane International,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Ebden M.,Millman J.,Ebden M.,196,204,263,243,1.57,2.25,4-6 6-2 6-4
Brisbane International,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Serra F.,Baghdatis M.,Baghdatis M.,69,20,715,1785,4.0,1.22,6-3 5-7 4-6
Brisbane International,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Soderling R.,Harrison R.,Soderling R.,5,173,5580,309,1.06,8.0,6-2 6-4
Brisbane International,2011-01-05,ATP250,Outdoor,Hard,2nd Round,3,Berankis R.,Mayer F.,Mayer F.,87,37,587,1128,2.37,1.53,4-6 6-4 4-6
Brisbane International,2011-01-05,ATP250,Outdoor,Hard,2nd Round,3,Giraldo S.,Becker B.,Giraldo S.,64,53,785,877,2.2,1.61,6-3 6-4
Brisbane International,2011-01-05,ATP250,Outdoor,Hard,2nd Round,3,Dolgopolov O.,Roddick A.,Roddick A.,48,8,940,3665,4.0,1.22,4-6 1-6
Brisbane International,2011-01-05,ATP250,Outdoor,Hard,2nd Round,3,Anderson K.,Lopez F.,Anderson K.,61,32,813,1300,1.53,2.37,6-3 6-1
Brisbane International,2011-01-05,ATP250,Outdoor,Hard,2nd Round,3,Kubot L.,Baghdatis M.,Baghdatis M.,70,20,695,1785,3.5,1.28,2-6 2-6
Brisbane International,2011-01-05,ATP250,Outdoor,Hard,2nd Round,3,Stepanek R.,Fish M.,Stepanek R.,62,16,795,1991,2.2,1.61,6-3 6-1
Brisbane International,2011-01-06,ATP250,Outdoor,Hard,2nd Round,3,Istomin D.,Ebden M.,Ebden M.,40,196,1031,263,1.28,3.5,4-6 4-6
Brisbane International,2011-01-06,ATP250,Outdoor,Hard,2nd Round,3,Soderling R.,Berrer M.,Soderling R.,5,58,5580,835,1.08,7.0,6-3 7-6
Brisbane International,2011-01-06,ATP250,Outdoor,Hard,Quarterfinals,3,Giraldo S.,Anderson K.,Anderson K.,64,61,785,813,2.37,1.53,6-2 3-6 4-6
Brisbane International,2011-01-06,ATP250,Outdoor,Hard,Quarterfinals,3,Roddick A.,Baghdatis M.,Roddick A.,8,20,3665,1785,1.4,2.75,6-2 6-3
Brisbane International,2011-01-07,ATP250,Outdoor,Hard,Quarterfinals,3,Mayer F.,Stepanek R.,Stepanek R.,37,62,1128,795,2.25,1.57,3-6 3-6
Brisbane International,2011-01-07,ATP250,Outdoor,Hard,Quarterfinals,3,Soderling R.,Ebden M.,Soderling R.,5,196,5580,263,1.03,11.0,6-3 6-2
Brisbane International,2011-01-08,ATP250,Outdoor,Hard,Semifinals,3,Stepanek R.,Soderling R.,Soderling R.,62,5,795,5580,3.5,1.28,3-6 5-7
Brisbane International,2011-01-08,ATP250,Outdoor,Hard,Semifinals,3,Roddick A.,Anderson K.,Roddick A.,8,61,3665,813,1.12,5.5,6-2 4-6 6-2
Brisbane International,2011-01-09,ATP250,Outdoor,Hard,The Final,3,Roddick A.,Soderling R.,Soderling R.,8,5,3665,5580,2.25,1.57,3-6 5-7
Chennai Open,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Kendrick R.,Gremelmayr D.,Kendrick R.,115,121,486,469,1.5,2.5,7-6 6-4
Chennai Open,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Bolelli S.,Phau B.,Phau B.,107,102,532,551,2.0,1.72,2-6 2-6
Chennai Open,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Nishikori K.,Cilic M.,Nishikori K.,98,14,554,2300,3.25,1.33,4-6 7-6 6-2
Chennai Open,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Haider-Maurer A.,Robert S.,Robert S.,119,122,476,460,1.5,2.5,4-6 4-6
Chennai Open,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Dodig I.,Daniel M.,Dodig I.,88,96,586,564,1.3,3.4,6-2 6-2
Chennai Open,2011-01-03,ATP250,Outdoor,Hard,1st Round,3,Schwank E.,Tipsarevic J.,Tipsarevic J.,74,49,655,935,5.0,1.14,3-6 4-6
Chennai Open,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Kudryavtsev A.,Bhambri Y.,Kudryavtsev A.,60,505,1006,60,1.4,2.75,6-2 6-1
Chennai Open,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Roger-Vasselin E.,Gasquet R.,Gasquet R.,124,30,456,1385,5.0,1.14,1-6 3-6
Chennai Open,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Malisse X.,Ilhan M.,Malisse X.,60,90,816,574,1.5,2.5,6-3 6-1
Chennai Open,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Gil F.,Berdych T.,Berdych T.,101,6,551,3955,9.0,1.05,0-6 1-6
Chennai Open,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Haase R.,Dancevic F.,Haase R.,65,269,778,172,1.33,3.25,6-7 6-4 6-4
Chennai Open,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Machado R.,Falla A.,Falla A.,93,105,573,540,2.62,1.44,5-7 3-6
Chennai Open,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Wawrinka S.,Bopanna R.,Wawrinka S.,21,626,1755,32,1.05,9.0,6-4 6-4
Chennai Open,2011-01-04,ATP250,Outdoor,Hard,1st Round,3,Devvarman S.,Goffin D.,Goffin D.,108,229,526,210,1.4,2.75,2-6 4-6
;
run;

